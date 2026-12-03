// xUnit tests for EventDeduplicator. Run: cd tests && dotnet test   (12 cases, all passing on .NET 8)
using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using FleetTelematics.Dedup;
using Xunit;

namespace FleetTelematics.Dedup.Tests
{
    public class EventDeduplicatorTests
    {
        private sealed class FakeClock
        {
            public DateTimeOffset Now = new(2025, 1, 1, 0, 0, 0, TimeSpan.Zero);
        }

        private static EventDeduplicator Make(FakeClock c, TimeSpan? window = null, int max = 1000) =>
            new(window ?? TimeSpan.FromHours(1), maxEntries: max, clock: () => c.Now, enableBackgroundSweep: false);

        [Fact]
        public void SecondSightingInsideWindowIsDuplicate()
        {
            var clock = new FakeClock();
            using var d = Make(clock);
            Assert.Equal(DedupResult.Accepted, d.TryAccept("a"));
            clock.Now += TimeSpan.FromMinutes(59);
            Assert.Equal(DedupResult.Duplicate, d.TryAccept("a"));
        }

        [Fact]
        public void SightingAfterWindowIsAcceptedAgain()
        {
            var clock = new FakeClock();
            using var d = Make(clock);
            d.TryAccept("a");
            clock.Now += TimeSpan.FromMinutes(61);
            Assert.Equal(DedupResult.Accepted, d.TryAccept("a"));
        }

        [Fact]
        public void SweepRemovesOnlyExpiredEntries()
        {
            var clock = new FakeClock();
            using var d = Make(clock);
            d.TryAccept("old");
            clock.Now += TimeSpan.FromMinutes(40);
            d.TryAccept("new");
            clock.Now += TimeSpan.FromMinutes(30);   // "old" is 70 min old, "new" is 30 min old
            Assert.Equal(1, d.Sweep());
            Assert.Equal(1, d.Count);
        }

        [Fact]
        public async Task ManyThreadsRacingOnSameIdYieldExactlyOneAccept()
        {
            using var d = new EventDeduplicator(enableBackgroundSweep: false);
            var results = new ConcurrentBag<DedupResult>();
            await Task.WhenAll(Enumerable.Range(0, 64).Select(_ => Task.Run(() => results.Add(d.TryAccept("same")))));
            Assert.Equal(1, results.Count(r => r == DedupResult.Accepted));
            Assert.Equal(63, results.Count(r => r == DedupResult.Duplicate));
        }

        [Fact]
        public async Task ExpiredEntryRaceYieldsExactlyOneAccept()
        {
            var clock = new FakeClock();
            using var d = Make(clock);
            d.TryAccept("x");
            clock.Now += TimeSpan.FromHours(2);       // entry is expired but not swept
            var results = new ConcurrentBag<DedupResult>();
            await Task.WhenAll(Enumerable.Range(0, 64).Select(_ => Task.Run(() => results.Add(d.TryAccept("x")))));
            Assert.Equal(1, results.Count(r => r == DedupResult.Accepted));
        }

        [Theory]
        [InlineData("{\"timestamp\":\"2022-01-01T00:00:00Z\"}")]                // no id
        [InlineData("{\"id\":1}")]                                              // no timestamp
        [InlineData("{\"id\":1,\"timestamp\":\"not a date\"}")]
        [InlineData("[1,2]")]
        [InlineData("{\"id\":null,\"timestamp\":\"2022-01-01T00:00:00Z\"}")]
        public void InvalidEventsAreReportedNotThrown(string json)
        {
            using var d = new EventDeduplicator(enableBackgroundSweep: false);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal(DedupResult.Invalid, d.TryAccept(doc.RootElement));
        }

        [Fact]
        public void NumericAndStringIdsAreTheSameKey()
        {
            using var d = new EventDeduplicator(enableBackgroundSweep: false);
            using var a = JsonDocument.Parse("{\"id\":42,\"timestamp\":\"2022-01-01T00:00:00Z\"}");
            using var b = JsonDocument.Parse("{\"id\":\"42\",\"timestamp\":\"2022-01-01T00:00:00Z\"}");
            Assert.Equal(DedupResult.Accepted, d.TryAccept(a.RootElement));
            Assert.Equal(DedupResult.Duplicate, d.TryAccept(b.RootElement));
        }

        [Fact]
        public void CapIsFailOpenAndMemoryStaysBounded()
        {
            var clock = new FakeClock();
            using var d = Make(clock, max: 10);
            for (var i = 0; i < 100; i++) Assert.Equal(DedupResult.Accepted, d.TryAccept($"id{i}"));
            Assert.Equal(10, d.Count);
        }
    }
}
