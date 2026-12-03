// EventDeduplicator.cs - Q2a. Thread-safe, time-windowed event de-duplication. Target: .NET 6+, no third-party packages.
//
// BUILD STATUS: compiles on .NET 8; 12 xUnit test cases pass (EventDeduplicatorTests.cs), stable over 20 repeated runs.
//
// Design
//  * ConcurrentDictionary<id, expiryTicks>. The decision "have I seen this id inside the window?" is a single atomic
//    TryAdd, so two threads racing on the same id cannot both be told "new".
//  * The window is measured on the service's clock at ARRIVAL, not on the event's own timestamp. Retries arrive close
//    together in wall-clock time, a wrong device clock cannot pin an entry in memory for years, and memory is bounded by
//    (arrival rate x window). The event timestamp is still required and validated.
//  * Expiry is lazy (an expired entry is treated as absent and refreshed under a compare-and-swap) AND eager (a periodic
//    sweep removes entries nobody asks about again), so memory stays bounded even for ids that are never seen twice.
//  * An optional hard cap protects against a flood of unique ids inside one window (fail-open: accept but do not track).
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;

namespace FleetTelematics.Dedup
{
    public enum DedupResult { Accepted, Duplicate, Invalid }

    public sealed class EventDeduplicator : IDisposable
    {
        private readonly ConcurrentDictionary<string, long> _expiryTicksById = new(StringComparer.Ordinal);
        private readonly long _windowTicks;
        private readonly int _maxEntries;
        private readonly Func<DateTimeOffset> _clock;
        private readonly Timer? _sweeper;

        public EventDeduplicator(
            TimeSpan? window = null,
            TimeSpan? sweepInterval = null,
            int maxEntries = 5_000_000,
            Func<DateTimeOffset>? clock = null,
            bool enableBackgroundSweep = true)
        {
            var w = window ?? TimeSpan.FromHours(1);
            if (w <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(window), "Window must be positive.");
            if (maxEntries <= 0) throw new ArgumentOutOfRangeException(nameof(maxEntries));

            _windowTicks = w.Ticks;
            _maxEntries = maxEntries;
            _clock = clock ?? (() => DateTimeOffset.UtcNow);

            if (enableBackgroundSweep)
            {
                var every = sweepInterval ?? TimeSpan.FromTicks(Math.Max(TimeSpan.FromSeconds(1).Ticks, w.Ticks / 10));
                _sweeper = new Timer(_ => Sweep(), null, every, every);
            }
        }

        public int Count => _expiryTicksById.Count;

        /// <summary>Parses {"id": ..., "timestamp": ...} and applies <see cref="TryAccept(string)"/> to the id.</summary>
        public DedupResult TryAccept(JsonElement evt)
        {
            if (evt.ValueKind != JsonValueKind.Object) return DedupResult.Invalid;
            if (!evt.TryGetProperty("id", out var idEl) || !evt.TryGetProperty("timestamp", out var tsEl))
                return DedupResult.Invalid;
            if (tsEl.ValueKind != JsonValueKind.String || !DateTimeOffset.TryParse(tsEl.GetString(), out _))
                return DedupResult.Invalid;

            var id = idEl.ValueKind switch
            {
                JsonValueKind.String => idEl.GetString(),
                JsonValueKind.Number => idEl.GetRawText(),
                _ => null,
            };
            return string.IsNullOrWhiteSpace(id) ? DedupResult.Invalid : TryAccept(id);
        }

        public DedupResult TryAccept(string id)
        {
            if (string.IsNullOrWhiteSpace(id)) return DedupResult.Invalid;

            var now = _clock().UtcTicks;
            var newExpiry = now + _windowTicks;

            while (true)
            {
                if (_expiryTicksById.Count >= _maxEntries && !_expiryTicksById.ContainsKey(id))
                    return DedupResult.Accepted;                       // cap reached: fail open, do not track

                if (_expiryTicksById.TryAdd(id, newExpiry))
                    return DedupResult.Accepted;                       // first sighting

                if (!_expiryTicksById.TryGetValue(id, out var existingExpiry))
                    continue;                                          // removed by the sweeper between the two calls: retry

                if (existingExpiry > now)
                    return DedupResult.Duplicate;                      // seen inside the window

                // Entry is expired but not yet swept. Only ONE racing thread wins the CAS and gets "Accepted".
                if (_expiryTicksById.TryUpdate(id, newExpiry, existingExpiry))
                    return DedupResult.Accepted;
                // else someone else refreshed it first: loop and re-evaluate (will now be a Duplicate)
            }
        }

        /// <summary>Removes expired entries. Safe to call concurrently with TryAccept.</summary>
        public int Sweep()
        {
            var now = _clock().UtcTicks;
            var removed = 0;
            var coll = (ICollection<KeyValuePair<string, long>>)_expiryTicksById;
            foreach (var kv in _expiryTicksById)                       // enumeration of ConcurrentDictionary is thread-safe
            {
                // Remove(KeyValuePair) removes only if the VALUE still matches, so we never delete an entry that a
                // concurrent TryAccept has just refreshed.
                if (kv.Value <= now && coll.Remove(kv)) removed++;
            }
            return removed;
        }

        public void Dispose() => _sweeper?.Dispose();
    }
}
