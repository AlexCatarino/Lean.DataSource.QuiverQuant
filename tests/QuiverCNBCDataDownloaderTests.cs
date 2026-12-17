/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
*/

using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Data.UniverseSelection;
using QuantConnect.DataProcessing;
using QuantConnect.DataSource;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Lean.Engine.DataFeeds.Enumerators.Factories;
using QuantConnect.Securities;

namespace QuantConnect.DataLibrary.Tests
{
    [TestFixture]
    public class QuiverCNBCDataDownloaderTests
    {
        private const string Sid = "AAPL R735QTJ8XC9X";
        private const string DeliveredRow = "20261207,20261206,0,Jim Cramer,catalyst";

        private string _root;
        private string _processed;
        private string _output;
        private string _dataFolder;

        [SetUp]
        public void SetUp()
        {
            _root = Path.Combine(Path.GetTempPath(), "quiver-cnbc-tests-" + Guid.NewGuid().ToString("N"));
            _processed = Path.Combine(_root, "processed", "quiver", "cnbc");
            _output = Path.Combine(_root, "output", "quiver", "cnbc");
            Directory.CreateDirectory(Path.Combine(_processed, "universe"));

            var mapFiles = Path.Combine(_root, "data", "equity", "usa", "map_files");
            Directory.CreateDirectory(mapFiles);
            using (var zip = ZipFile.Open(Path.Combine(mapFiles, "map_files_20261128.zip"), ZipArchiveMode.Create))
            using (var writer = new StreamWriter(zip.CreateEntry("aapl.csv").Open()))
            {
                writer.Write("19980102,aapl,Q\n20501231,aapl,Q\n");
            }

            _dataFolder = Config.Get("data-folder");
            Config.Set("data-folder", Path.Combine(_root, "data"));
            Config.Set("map-file-provider-lookup-date", "20261128");
            Globals.Reset();
        }

        [TearDown]
        public void TearDown()
        {
            Config.Set("data-folder", _dataFolder);
            Config.Set("map-file-provider-lookup-date", string.Empty);
            Globals.Reset();
            Directory.Delete(_root, true);
        }

        [Test]
        public void RunAddsNewRowsForTheNextDayAndKeepsTheDeliveredRows()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");

            Run("20261209", "20261206", Advice("Jim Cramer", "catalyst"));
            Run("20261209", "20261208", Advice("Steve Weiss", "bearish", "Sell"));

            CollectionAssert.AreEqual(new[] { DeliveredRow, "20261209,20261208,1,Steve Weiss,bearish" }, Read("aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261209.csv" }, UniverseFiles());
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,20261208,1,Steve Weiss,bearish" }, Read(Path.Combine("universe", "20261209.csv")));
        }

        [Test]
        public void SecondRunOnADayWritesNothingAndTheNextDayAddsItsRows()
        {
            Run("20261209", "20261207", Advice("Jim Cramer", "catalyst"));
            Publish();

            // Live may have read the rows dated 20261209 already
            Run("20261209", "20261208", Advice("Steve Weiss", "bearish", "Sell"));
            CollectionAssert.IsEmpty(UniverseFiles());
            Publish();

            // The next run's response no longer has it: it comes from the ledger
            Run("20261210", "20261209", Advice("Jim Cramer", "catalyst", "Hold", "MSFT"));
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,20261208,1,Steve Weiss,bearish" }, Read(Path.Combine("universe", "20261210.csv")));
        }

        [Test]
        public void RetryOverAFailedRunsOutputAddsItsRows()
        {
            Run("20261209", "20261207", Advice("Jim Cramer", "catalyst"));
            // The run failed before its universe file was written
            File.Delete(Path.Combine(_output, "universe", "20261209.csv"));

            Run("20261209", "20261207", Advice("Jim Cramer", "catalyst"));

            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,20261207,0,Jim Cramer,catalyst" }, Read(Path.Combine("universe", "20261209.csv")));
            CollectionAssert.AreEqual(new[] { "20261209,20261207,0,Jim Cramer,catalyst" }, Read("aapl.csv"));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void RetryAfterAPartialPublicationCompletesItOnce(bool tickerFilePublished)
        {
            Run("20261209", "20261207", Advice("Jim Cramer", "catalyst"));
            var published = tickerFilePublished ? "aapl.csv" : Path.Combine("universe", "20261209.csv");
            Deliver(published, Read(published));
            Directory.Delete(_output, true);

            // The advice is not fetched again
            foreach (var day in new[] { "20261209", "20261210", "20261211" })
            {
                Run(day, "20261209", Advice("Steve Weiss", "bearish", "Sell", "MSFT"));
                Publish();
            }

            var folder = Path.Combine(_root, "data", "alternative", "quiver", "cnbc");
            var universe = Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).ToList();
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,20261207,0,Jim Cramer,catalyst" }, universe);
            Assert.AreEqual(1, File.ReadAllLines(Path.Combine(_processed, "aapl.csv")).Length);
        }

        [Test]
        public void AdviceUploadedTwoWeeksLateIsInTheWindow()
        {
            // Aired on 11-24, uploaded on 12-08, as Quiver's late batches are
            RunWindow("20261210", new() { [new(2026, 11, 24)] = [Advice("Jim Cramer", "Late", uploaded: "2026-12-08T15:00:00.000")] });

            StringAssert.Contains("Jim Cramer", Read("aapl.csv").Single());
        }

        [Test]
        public void HistoryRebuildPublishesAdviceUploadedAMonthLateOnceTheDayAfterItsUpload()
        {
            // Aired on 03-06, uploaded on 04-06, past any daily window
            var responses = new Dictionary<DateTime, string>
            {
                [new(2026, 3, 5)] = $"[{Advice("Steve Weiss", "bearish", "Sell", uploaded: "2026-03-05T22:00:00.000")}]",
                [new(2026, 3, 6)] = $"[{Advice("Jim Cramer", "Late", uploaded: "2026-04-06T15:00:00.000")}]"
            };
            for (var day = new DateTime(2026, 3, 6); day <= new DateTime(2026, 4, 8); day = day.AddDays(1))
            {
                using var downloader = new QuiverCNBCDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
                Assert.IsTrue(downloader.RunHistory(responses, day.AddHours(6)));
                Publish();
            }

            CollectionAssert.AreEqual(new[] { "20260307,20260305,1,Steve Weiss,bearish", "20260408,20260306,0,Jim Cramer,Late" },
                File.ReadAllLines(Path.Combine(_processed, "aapl.csv")));
            var universe = Directory.GetFiles(Path.Combine(_processed, "universe")).Order()
                .SelectMany(x => File.ReadAllLines(x).Select(line => $"{Path.GetFileNameWithoutExtension(x)}: {line}"));
            CollectionAssert.AreEqual(new[] { $"20260309: {Sid},AAPL,20260305,1,Steve Weiss,bearish", $"20260408: {Sid},AAPL,20260306,0,Jim Cramer,Late" }, universe);
        }

        [TestCase(null)]
        [TestCase("2026-03-06T15:00:00.000")]
        public void HistoryRebuildPublishesAdviceNoEarlierThanTheDayAfterTheDayItIsFor(string uploaded)
        {
            // Advice for 03-10 with no upload time, or one before its day
            var upload = uploaded == null ? "null" : $"\"{uploaded}\"";
            var responses = new Dictionary<DateTime, string>
            {
                [new(2026, 3, 10)] = $$"""[{"Ticker": "AAPL", "Traders": "Jim Cramer", "Notes": "early", "Direction": "Buy", "Upload_Time": {{upload}}}]"""
            };
            for (var day = new DateTime(2026, 3, 2); day <= new DateTime(2026, 3, 12); day = day.AddDays(1))
            {
                using var downloader = new QuiverCNBCDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
                downloader.RunHistory(responses, day.AddHours(6));
                Publish();
            }

            // The run of 03-11 is the first to fetch 03-10
            CollectionAssert.AreEqual(new[] { "20260312,20260310,0,Jim Cramer,early" }, File.ReadAllLines(Path.Combine(_processed, "aapl.csv")));
            CollectionAssert.AreEqual(new[] { "20260312.csv" }, Directory.GetFiles(Path.Combine(_processed, "universe")).Select(Path.GetFileName));
        }

        [Test]
        public void WeekendRenameKeepsOneCopyOfEachOutputPastTheWindow()
        {
            // FNGU becomes FNGA on Monday 03-03: Saturday's ticker row is FNGU's, Monday's universe row FNGA's
            AddMapFileRows("fngu", "19980102,fngu", "20250302,fngu", "20501231,fnga");
            Run("20250301", "20250227", Advice("Jim Cramer", "levered", ticker: "FNGU"));
            StringAssert.StartsWith("20250301,", Read("fngu.csv").Single());
            StringAssert.StartsWith("FNGU R735QTJ8XC9X,FNGA,", Read(Path.Combine("universe", "20250303.csv")).Single());
            Publish();

            RunDaily("20250302", "20250415");
            Assert.IsFalse(File.Exists(Path.Combine(_processed, "fnga.csv")));
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains("levered")));
        }

        [Test]
        public void PartialPublicationRepairedAfterAMissedRunStaysOnceThroughTheReconciliation()
        {
            Run("20261209", "20261123", Advice("Jim Cramer", "catalyst"));
            var published = Path.Combine("universe", "20261209.csv");
            Deliver(published, Read(published));
            Directory.Delete(_output, true);

            // 12-10 does not run; the repair dates the ticker row two days after the universe row
            RunDaily("20261211", "20270131");
            Assert.AreEqual(1, File.ReadAllLines(Path.Combine(_processed, "aapl.csv")).Length);
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains("catalyst")));
        }

        [Test]
        public void RunThatCrossesMidnightPublishesForTheDayAfterItEnds()
        {
            // Sunday 23:55 UTC: each request takes a minute, so the window is fetched on Monday
            using var downloader = new ClockDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"),
                new DateTime(2026, 12, 13, 23, 55, 0), Advice("Jim Cramer", "catalyst"));

            Assert.IsTrue(downloader.RunWindow(Parse("20261213"), 0, () => downloader.Now.Date.AddDays(1)));

            // Live read Monday's file at its start
            StringAssert.StartsWith("20261215,", Read("aapl.csv").Single());
            CollectionAssert.AreEqual(new[] { "20261215.csv" }, UniverseFiles());
        }

        /// <summary>
        /// Answers the window's last day with advice, a minute per request
        /// </summary>
        private class ClockDownloader(string output, string processed, DateTime now, string advice)
            : QuiverCNBCDataDownloader(output, processed, "token")
        {
            public DateTime Now { get; private set; } = now;

            public override bool Run(DateTime processDate)
            {
                Now = Now.AddMinutes(1);
                AddFetched(processDate == new DateTime(2026, 12, 13) ? $"[{advice}]" : "[]", processDate);
                return true;
            }
        }

        [Test]
        public void ReplayGivesARunOnlyTheAdviceUploadedBeforeIt()
        {
            using (var downloader = new QuiverCNBCDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token"))
            {
                // Run on 12-10, for availability on 12-11: the 12-09 advice was uploaded on 12-13
                downloader.AddFetched($"[{Advice("Jim Cramer", "catalyst", uploaded: "2026-12-13T15:00:00.000")}," +
                    $"{Advice("Steve Weiss", "bearish", "Sell", "MSFT", "2026-12-10T01:00:00.000")}]", Parse("20261209"), Parse("20261211"));
                Assert.IsTrue(downloader.Flush(Parse("20261211")));
            }
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            Publish();

            using (var downloader = new QuiverCNBCDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token"))
            {
                downloader.AddFetched($"[{Advice("Jim Cramer", "catalyst", uploaded: "2026-12-13T15:00:00.000")}]", Parse("20261209"), Parse("20261215"));
                Assert.IsTrue(downloader.Flush(Parse("20261215")));
            }
            CollectionAssert.AreEqual(new[] { "20261215,20261209,0,Jim Cramer,catalyst" }, Read("aapl.csv"));
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,20261209,0,Jim Cramer,catalyst" }, Read(Path.Combine("universe", "20261215.csv")));
        }

        [Test]
        public void FailedProcessingDateFailsTheRun()
        {
            using var downloader = new FailingDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), Parse("20261208"), Advice("Jim Cramer", "catalyst"));

            Assert.IsFalse(downloader.RunWindow(Parse("20261208"), 0, () => Parse("20261209")));
            Assert.AreEqual(1, Read("aapl.csv").Length);
        }

        [Test]
        public void EmptyResponseForTheProcessingDateIsNoFailure()
        {
            using var downloader = new FailingDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), DateTime.MinValue, Advice("Jim Cramer", "catalyst"));

            Assert.IsTrue(downloader.RunWindow(Parse("20261208"), 0, () => Parse("20261209")));
        }

        /// <summary>
        /// Answers the window from memory: the advice on 12-07, empty responses on the other days, a failed request on <paramref name="failing"/>
        /// </summary>
        private class FailingDownloader(string output, string processed, DateTime failing, string advice)
            : QuiverCNBCDataDownloader(output, processed, "token")
        {
            public override bool Run(DateTime processDate)
            {
                if (processDate == failing)
                {
                    return false;
                }
                AddFetched(processDate == new DateTime(2026, 12, 7) ? $"[{advice}]" : "[]", processDate);
                return true;
            }
        }

        [Test]
        public void RunWritesNothingWhenEveryRowIsDelivered()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");

            Run("20261209", "20261206", Advice("Jim Cramer", "catalyst"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [TestCase(true)]
        [TestCase(false)]
        public void LiveGetsWhatABacktestGetsAndNothingBeforeItWasFetched(bool universe)
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 8, 6, 0, 0));
            var live = CreateLiveEnumerator(universe, new DateTime(2026, 12, 7, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // The day's run, a second run later that day with another advice, then the next day's run
            Run("20261209", "20261207", Advice("Jim Cramer", "catalyst"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 7, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261209", "20261208", Advice("Steve Weiss", "bearish", "Sell"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 15, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261210", "20261208", Advice("Steve Weiss", "bearish", "Sell"));
            Publish();
            foreach (var time in new[] { new DateTime(2026, 12, 9, 7, 30, 0), new DateTime(2026, 12, 10, 1, 0, 0) })
            {
                timeProvider.SetCurrentTimeUtc(time);
                received.AddRange(ReadLive(live));
            }

            // Each run's rows reach live at the start of the day after it, as a backtest reading the files gets them
            CollectionAssert.AreEqual(new[] { "20261209 00:00: Jim Cramer", "20261210 00:00: Steve Weiss" }, received);
            if (universe)
            {
                // A backtest reads each day's file
                var folder = Path.Combine(_root, "data", "alternative", "quiver", "cnbc", "universe");
                CollectionAssert.AreEqual(new[] { "20261209.csv", "20261210.csv" }, Directory.GetFiles(folder).Select(Path.GetFileName).OrderBy(x => x));
            }
            else
            {
                // A backtest reads the whole ticker file, as a reader started now does
                var backtest = CreateLiveEnumerator(false, new DateTime(2026, 12, 7, 12, 0, 0), new ManualTimeProvider(new DateTime(2026, 12, 10, 1, 0, 0)));
                CollectionAssert.AreEqual(received, ReadLive(backtest));
            }
        }

        [Test]
        public void WeekendRowsGoToMondaysUniverseFile()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 12, 1, 0, 0));
            var live = CreateLiveEnumerator(true, new DateTime(2026, 12, 12, 1, 0, 0), timeProvider);
            var received = ReadLive(live);
            var advice = new Dictionary<DateTime, string[]>
            {
                [new(2026, 12, 10)] = [Advice("Jim Cramer", "catalyst")],
                [new(2026, 12, 11)] = [Advice("Steve Weiss", "bearish", "Sell")],
                [new(2026, 12, 12)] = [Advice("Josh Brown", "upgrade")]
            };

            // Friday's run, then a second one that finds late advice of Thursday's
            RunWindow("20261212", advice);
            Publish();
            advice[new(2026, 12, 10)] = [.. advice[new(2026, 12, 10)], Advice("Mike Khouw", "options")];
            RunWindow("20261212", advice);
            Publish();
            // Saturday's run, then Sunday's, which adds to Monday's file before live opens it
            RunWindow("20261213", advice);
            Publish();
            RunWindow("20261214", advice);
            Publish();
            RunWindow("20261215", advice);
            Publish();
            foreach (var day in new[] { 13, 14, 15 })
            {
                timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, day, 1, 0, 0));
                received.AddRange(ReadLive(live));
            }

            // Ticker rows keep their day; the universe selects Friday's and Saturday's at Monday's start, before the open
            var folder = Path.Combine(_root, "data", "alternative", "quiver", "cnbc");
            CollectionAssert.AreEqual(new[] { "20261212", "20261213", "20261213", "20261214" }, File.ReadAllLines(Path.Combine(folder, "aapl.csv")).Select(x => x[..8]));
            CollectionAssert.AreEqual(new[] { "20261214.csv" }, Directory.GetFiles(Path.Combine(folder, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            CollectionAssert.AreEqual(new[] { "20261214 00:00: Jim Cramer, Josh Brown, Mike Khouw, Steve Weiss" }, received);
        }

        /// <summary>
        /// A run through the window the processing fetches, with the configured look-back of 0
        /// </summary>
        private void RunWindow(string availableDate, Dictionary<DateTime, string[]> advice)
        {
            using var downloader = new QuiverCNBCDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            foreach (var fetched in QuiverCNBCDataDownloader.FetchDates(Parse(availableDate).AddDays(-2), 0))
            {
                downloader.AddFetched($"[{string.Join(",", advice.GetValueOrDefault(fetched) ?? [])}]", fetched);
            }
            Assert.IsTrue(downloader.Flush(Parse(availableDate)));
        }

        private void Run(string availableDate, string adviceDate, params string[] advice)
        {
            using var downloader = new QuiverCNBCDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            downloader.AddFetched($"[{string.Join(",", advice)}]", Parse(adviceDate));
            Assert.IsTrue(downloader.Flush(Parse(availableDate)));
        }

        /// <summary>
        /// Daily runs, each published, whose response has only unrelated advice
        /// </summary>
        private void RunDaily(string first, string last)
        {
            for (var date = Parse(first); date <= Parse(last); date = date.AddDays(1))
            {
                Run($"{date:yyyyMMdd}", $"{date.AddDays(-2):yyyyMMdd}", Advice("Steve Weiss", "bearish", "Sell", "UWHR"));
                Publish();
            }
        }

        private string[] DeliveredUniverse() => Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).ToArray();

        private void AddMapFileRows(string name, params string[] rows)
        {
            using var zip = ZipFile.Open(Path.Combine(_root, "data", "equity", "usa", "map_files", "map_files_20261128.zip"), ZipArchiveMode.Update);
            using var writer = new StreamWriter(zip.CreateEntry($"{name}.csv").Open());
            writer.Write(string.Concat(rows.Select(x => $"{x},Q\n")));
        }

        private static DateTime Parse(string date) => DateTime.ParseExact(date, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);

        private void Deliver(string name, params string[] lines) => File.WriteAllLines(Path.Combine(_processed, name), lines);

        /// <summary>
        /// Moves the run's files where live algorithms and the next run read them
        /// </summary>
        private void Publish()
        {
            var live = Path.Combine(_root, "data", "alternative", "quiver", "cnbc");
            foreach (var path in Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories))
            {
                var name = Path.GetRelativePath(_output, path);
                foreach (var target in new[] { Path.Combine(_processed, name), Path.Combine(live, name) })
                {
                    Directory.CreateDirectory(Path.GetDirectoryName(target));
                    File.Copy(path, target, true);
                }
                File.Delete(path);
            }
        }

        private string[] Read(string name) => File.ReadAllLines(Path.Combine(_output, name));

        private string[] UniverseFiles()
        {
            var universe = Path.Combine(_output, "universe");
            return Directory.Exists(universe) ? Directory.GetFiles(universe).Select(Path.GetFileName).OrderBy(x => x).ToArray() : [];
        }

        private static string Advice(string traders, string notes, string direction = "Buy", string ticker = "AAPL", string uploaded = "2026-12-01T00:00:00.000") =>
            $$"""{"Ticker": "{{ticker}}", "Traders": "{{traders}}", "Notes": "{{notes}}", "Direction": "{{direction}}", "Upload_Time": "{{uploaded}}"}""";

        /// <summary>
        /// A live reader of the universe, or of AAPL's ticker file
        /// </summary>
        private static IEnumerator<BaseData> CreateLiveEnumerator(bool universe, DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var type = universe ? typeof(QuiverCNBCsUniverse) : typeof(QuiverCNBCs);
            var symbol = Symbol.Create(universe ? "QuiverCNBCsUniverse" : "AAPL", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(type, symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(true, null, security, config, algorithmStart, algorithmStart.AddDays(5));
            return new LiveCustomDataSubscriptionEnumeratorFactory(timeProvider, null).CreateEnumerator(request, new DefaultDataProvider());
        }

        /// <summary>
        /// The data live gets now, each as its end time and the traders on its rows
        /// </summary>
        private static List<string> ReadLive(IEnumerator<BaseData> live)
        {
            List<string> received = [];
            while (live.MoveNext() && live.Current != null)
            {
                var selection = (BaseDataCollection)live.Current;
                received.Add($"{selection.EndTime:yyyyMMdd HH:mm}: " +
                    string.Join(", ", selection.Data.Select(x => x is QuiverCNBC advice ? advice.Traders : ((QuiverCNBCsUniverse)x).Traders).OrderBy(x => x)));
            }
            return received;
        }
    }
}
