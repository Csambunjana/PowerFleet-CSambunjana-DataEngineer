// EventConsumerService.cs - corrected version of resources/event_consumer.cs (Q1b: the three most critical fixes,
// plus the small changes they force). Target: .NET 6+, Confluent.Kafka 2.x, Npgsql 7+.
//
// BUILD STATUS: compiles on .NET 8 with 0 warnings. NOT EXECUTED: it needs a live Kafka broker and Postgres, which
// were not available. See ANSWERS.md for the reasoning and the test plan (1c).
//
// Required once in the database (idempotency key):
//   ALTER TABLE driver_events ADD CONSTRAINT uq_driver_events_event_id UNIQUE (event_id);
//
// The three fixes
//   FIX 1  Offsets are committed only AFTER the batch is durably written (no auto-commit),
//          and AutoOffsetReset = Earliest.                       -> reported issue 3 (missing events)
//   FIX 2  One parameterised, idempotent, atomic INSERT per batch  -> reported issue 1 (duplicates) + SQL injection
//   FIX 3  Bounded buffer, bounded retries, fail-fast, dead-letter -> reported issue 2 (memory growth) + silent data loss
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using Confluent.Kafka;
using Npgsql;

namespace FleetTelematics.EventConsumer
{
    public sealed class EventConsumerOptions
    {
        public string BootstrapServers { get; init; } = "";
        public string Topic { get; init; } = "driver-events";
        public string DeadLetterTopic { get; init; } = "driver-events.dlq";
        public string GroupId { get; init; } = "event-consumer-group";
        public string ConnectionString { get; init; } = "";
        public int BatchSize { get; init; } = 500;
        public TimeSpan MaxBatchAge { get; init; } = TimeSpan.FromSeconds(2);   // flush on time too, not only on size
        public int MaxDbAttempts { get; init; } = 5;

        // Secrets and endpoints come from the environment / secret store, never from source control.
        public static EventConsumerOptions FromEnvironment() => new()
        {
            BootstrapServers = Required("KAFKA_BOOTSTRAP_SERVERS"),
            ConnectionString = Required("FLEET_DB_CONNECTION_STRING"),
        };

        private static string Required(string name) =>
            Environment.GetEnvironmentVariable(name)
            ?? throw new InvalidOperationException($"Environment variable {name} is required.");
    }

    public sealed class EventConsumerService : IDisposable
    {
        private readonly EventConsumerOptions _opt;
        private readonly NpgsqlDataSource _db;                       // pooled; no single long-lived connection to go stale

        // State for the batch currently being assembled. Always bounded by BatchSize.
        private readonly List<DriverEvent> _batch = new();
        private readonly Dictionary<TopicPartition, long> _nextOffsets = new();   // partition -> (last consumed offset + 1)
        private readonly Stopwatch _batchAge = new();

        private static readonly JsonSerializerOptions Json = new()
        {
            PropertyNameCaseInsensitive = true,
            NumberHandling = JsonNumberHandling.AllowReadingFromString,
        };

        public EventConsumerService(EventConsumerOptions options)
        {
            _opt = options;
            _db = NpgsqlDataSource.Create(options.ConnectionString);
        }

        public void Run(CancellationToken ct)
        {
            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = _opt.BootstrapServers,
                GroupId = _opt.GroupId,
                // FIX 1: with Latest, a new group (or expired offsets) silently skips everything produced while we were down.
                AutoOffsetReset = AutoOffsetReset.Earliest,
                // FIX 1: auto-commit acknowledged messages every 5s regardless of whether they reached the DB. A crash then
                // lost up to a full buffer. We now commit explicit offsets after the write succeeds.
                EnableAutoCommit = false,
                EnableAutoOffsetStore = false,
            };

            using var consumer = new ConsumerBuilder<string, string>(consumerConfig)
                // On rebalance, finish and commit what we hold so the new owner neither repeats nor loses it.
                .SetPartitionsRevokedHandler((c, _) => FlushAndCommit(c))
                // Partitions were taken away without notice: we cannot commit them. Drop the buffer;
                // the idempotent insert makes the re-delivery harmless.
                .SetPartitionsLostHandler((_, _) => ResetBatch())
                .SetErrorHandler((_, e) => Log($"Kafka error: {e.Reason} (fatal={e.IsFatal})"))
                .Build();

            using var deadLetter = new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = _opt.BootstrapServers,
                Acks = Acks.All,
                EnableIdempotence = true,
            }).Build();

            consumer.Subscribe(_opt.Topic);
            Log($"Started consuming from {_opt.Topic}");

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    ConsumeResult<string, string>? result = null;
                    try
                    {
                        result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                    }
                    catch (ConsumeException ex) when (!ex.Error.IsFatal)
                    {
                        Log($"Consume error: {ex.Error.Reason}");   // transient broker/network problem; librdkafka retries
                        Thread.Sleep(1000);                          // avoid a hot loop
                    }

                    if (result?.Message != null)
                        Accept(result, deadLetter);

                    if (ShouldFlush())
                        FlushAndCommit(consumer);
                }

                FlushAndCommit(consumer);   // graceful shutdown: nothing buffered is left behind
            }
            finally
            {
                consumer.Close();           // leave the group cleanly so partitions are reassigned immediately
            }
            // Any other exception (DB down after retries, fatal Kafka error) propagates: the process exits, the orchestrator
            // restarts it, and consumption resumes from the last COMMITTED offset. Duplicates are absorbed by ON CONFLICT.
        }

        private void Accept(ConsumeResult<string, string> result, IProducer<string, string> deadLetter)
        {
            if (_nextOffsets.Count == 0) _batchAge.Restart();

            var evt = TryParse(result.Message.Value);
            if (evt == null)
            {
                // FIX 3: a malformed message used to be logged and dropped (its offset auto-committed): silent data loss.
                // Park it where it can be inspected and replayed. The produce is synchronous so that we only
                // advance the offset once the DLQ has acknowledged it.
                deadLetter.ProduceAsync(_opt.DeadLetterTopic, new Message<string, string>
                {
                    Key = result.Message.Key,
                    Value = result.Message.Value,
                    Headers = new Headers { { "source-offset", System.Text.Encoding.UTF8.GetBytes(result.TopicPartitionOffset.ToString()) } },
                }).GetAwaiter().GetResult();
            }
            else
            {
                _batch.Add(evt);
            }

            _nextOffsets[result.TopicPartition] = result.Offset.Value + 1;
        }

        private bool ShouldFlush() =>
            _nextOffsets.Count > 0 &&
            (_batch.Count >= _opt.BatchSize || _batchAge.Elapsed >= _opt.MaxBatchAge);

        private void FlushAndCommit(IConsumer<string, string> consumer)
        {
            if (_nextOffsets.Count == 0) return;

            if (_batch.Count > 0)
                WriteWithRetry(_batch);   // throws if still failing: we must NOT commit or keep consuming

            // FIX 1: commit strictly after the write. If we crash between the two lines, the batch is re-read and the
            // idempotent insert ignores it. At-least-once delivery + idempotent sink = effectively-once.
            consumer.Commit(_nextOffsets.Select(kv => new TopicPartitionOffset(kv.Key, new Offset(kv.Value))));

            // FIX 3: cleared only after success. (The original cleared nothing on failure, so the buffer grew without
            // bound and every retry re-inserted the same rows.)
            Log($"Flushed {_batch.Count} events to database");   // original logged Count after Clear(): always 0
            ResetBatch();
        }

        private void ResetBatch()
        {
            _batch.Clear();
            _nextOffsets.Clear();
            _batchAge.Reset();
        }

        private void WriteWithRetry(List<DriverEvent> batch)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    WriteBatch(batch);
                    return;
                }
                catch (Exception ex) when (attempt < _opt.MaxDbAttempts && IsTransient(ex))
                {
                    var delay = TimeSpan.FromSeconds(Math.Pow(2, attempt - 1));   // 1s, 2s, 4s, 8s
                    Log($"DB write failed (attempt {attempt}/{_opt.MaxDbAttempts}): {ex.Message}. Retrying in {delay.TotalSeconds}s");
                    Thread.Sleep(delay);   // we are not calling Consume meanwhile, so memory stays flat (backpressure)
                }
            }
        }

        private static bool IsTransient(Exception ex) =>
            ex is TimeoutException || (ex is NpgsqlException { IsTransient: true });

        // FIX 2: one round trip, one atomic statement (all rows or none), values bound as parameters (no SQL injection),
        // and ON CONFLICT DO NOTHING so replays and rebalances cannot create duplicates.
        private void WriteBatch(List<DriverEvent> batch)
        {
            const string sql = @"
                INSERT INTO driver_events (event_id, driver_id, organisation_id, event_name, event_duration, timestamp)
                SELECT * FROM unnest(@ids, @drivers, @orgs, @names, @durations, @timestamps)
                ON CONFLICT (event_id) DO NOTHING";

            using var cmd = _db.CreateCommand(sql);
            cmd.Parameters.AddWithValue("ids", batch.Select(e => e.Id).ToArray());
            cmd.Parameters.AddWithValue("drivers", batch.Select(e => e.DriverId).ToArray());
            cmd.Parameters.AddWithValue("orgs", batch.Select(e => e.OrganisationId).ToArray());
            cmd.Parameters.AddWithValue("names", batch.Select(e => e.EventName!).ToArray());
            cmd.Parameters.AddWithValue("durations", batch.Select(e => e.EventDuration).ToArray());
            cmd.Parameters.AddWithValue("timestamps", batch.Select(e => e.Timestamp.UtcDateTime).ToArray());
            cmd.ExecuteNonQuery();
        }

        private static DriverEvent? TryParse(string? payload)
        {
            try
            {
                var evt = JsonSerializer.Deserialize<DriverEvent>(payload ?? "", Json);
                return evt is { Id: > 0, EventName: not null and not "" } && evt.EventDuration >= 0 ? evt : null;
            }
            catch (JsonException)
            {
                return null;
            }
        }

        private static void Log(string message) => Console.WriteLine($"{DateTimeOffset.UtcNow:O} {message}");

        public void Dispose() => _db.Dispose();
    }

    // Names match the JSON in data/events.json (snake_case, numeric ids). The original class had PascalCase properties and
    // string ids with default System.Text.Json settings, which cannot bind "event_name" or a numeric "id": every field
    // would be null/0 or the call would throw. Confirm against the real topic schema.
    public sealed class DriverEvent
    {
        [JsonPropertyName("id")] public long Id { get; set; }
        [JsonPropertyName("driver_id")] public long DriverId { get; set; }
        [JsonPropertyName("organisation_id")] public long OrganisationId { get; set; }
        [JsonPropertyName("event_name")] public string? EventName { get; set; }
        [JsonPropertyName("event_duration")] public double EventDuration { get; set; }
        [JsonPropertyName("timestamp")] public DateTimeOffset Timestamp { get; set; }   // was string, interpolated into SQL
    }
}
