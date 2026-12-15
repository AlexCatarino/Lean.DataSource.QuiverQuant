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
    public class QuiverInsiderTradingDataDownloaderTests
    {
        private const string Sid = "AAPL R735QTJ8XC9X";
        private const string DeliveredRow = "20261207,20261206153000,20261205,P,150.25,100,500,A,D,Jane Doe,CEO,F,T,F,F";

        private string _root;
        private string _processed;
        private string _output;
        private string _dataFolder;

        [SetUp]
        public void SetUp()
        {
            _root = Path.Combine(Path.GetTempPath(), "quiver-insider-tests-" + Guid.NewGuid().ToString("N"));
            _processed = Path.Combine(_root, "processed", "quiver", "insidertrading");
            _output = Path.Combine(_root, "output", "quiver", "insidertrading");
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
        public void RunAddsNewTradesForTheNextDayAndKeepsTheDeliveredRows()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");

            // The delivered trade, now with its filing time, and a new one
            Run("20261209", Trade("Jane Doe", "2026-12-05", "2026-12-06T15:30:00.000", "2026-12-06T15:35:00.000"),
                Trade("John Roe", "2026-12-07", "2026-12-07T23:57:13.000", "2026-12-08T00:00:09.252"));

            var lines = Read("aapl.csv");
            Assert.AreEqual(2, lines.Length);
            Assert.AreEqual(DeliveredRow, lines[0]);
            StringAssert.StartsWith("20261209,20261207235713,20261207,P,", lines[1]);
            StringAssert.Contains(",John Roe,", lines[1]);
            CollectionAssert.AreEqual(new[] { "20261209.csv" }, UniverseFiles());
            var universe = Read(Path.Combine("universe", "20261209.csv"));
            Assert.AreEqual(1, universe.Length);
            Assert.AreEqual($"{Sid},AAPL,{lines[1][9..]}", universe[0]);
        }

        [Test]
        public void SecondRunOnADayWritesNothingAndTheNextDayAddsItsTrades()
        {
            string[] trades = [Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000")];
            Run("20261209", trades);
            Publish();

            // Live may have read the rows dated 20261209 already
            trades = [.. trades, Trade("John Roe", "2026-12-08", "2026-12-08T14:00:00.000", "2026-12-08T14:05:00.000")];
            Run("20261209", trades);
            CollectionAssert.IsEmpty(UniverseFiles());

            Run("20261210", trades);
            var universe = Read(Path.Combine("universe", "20261210.csv"));
            Assert.AreEqual(1, universe.Length);
            StringAssert.Contains(",John Roe,", universe[0]);
        }

        [Test]
        public void UnmappedTickerReachesTheUniverseOnceItMaps()
        {
            string[] trades = [Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000", "NEWC")];
            Run("20261209", trades);
            StringAssert.StartsWith("20261209,", Read("newc.csv").Single());
            CollectionAssert.IsEmpty(UniverseFiles());
            Publish();

            AddMapFile("newc", "20261209");
            Run("20261210", trades);

            // The ticker file keeps the row of its day; the universe gets it with this run's day
            Assert.IsFalse(File.Exists(Path.Combine(_output, "newc.csv")));
            StringAssert.Contains(",NEWC,", Read(Path.Combine("universe", "20261210.csv")).Single());
        }

        [Test]
        public void UnmappedTickerKeepsGettingItsTickerFile()
        {
            Run("20261209", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000", "UWHR"));
            Publish();
            Run("20261210", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000", "UWHR"),
                Trade("John Roe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "UWHR"));

            CollectionAssert.AreEqual(new[] { "20261209", "20261210" }, Read("uwhr.csv").Select(x => x[..8]));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [Test]
        public void RetryOverAFailedRunsOutputAddsItsTrades()
        {
            string[] trades = [Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000")];
            Run("20261209", trades);
            // The run failed before its universe file was written
            File.Delete(Path.Combine(_output, "universe", "20261209.csv"));

            Run("20261209", trades);

            Assert.AreEqual(1, Read(Path.Combine("universe", "20261209.csv")).Length);
            Assert.AreEqual(1, Read("aapl.csv").Length);
        }

        [Test]
        public void RunWritesNothingWhenEveryTradeIsDelivered()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");

            Run("20261209", Trade("Jane Doe", "2026-12-05", "2026-12-06T15:30:00.000", "2026-12-06T15:35:00.000"));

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
            string[] trades = [Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000")];

            // The day's run at 07:10 UTC, a second run at 15:00 with a trade filed in between, then the next day's run
            Run("20261209", trades);
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 7, 30, 0));
            received.AddRange(ReadLive(live));
            trades = [.. trades, Trade("John Roe", "2026-12-08", "2026-12-08T14:00:00.000", "2026-12-08T14:05:00.000")];
            Run("20261209", trades);
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 15, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261210", trades);
            Publish();
            foreach (var time in new[] { new DateTime(2026, 12, 9, 7, 30, 0), new DateTime(2026, 12, 10, 1, 0, 0) })
            {
                timeProvider.SetCurrentTimeUtc(time);
                received.AddRange(ReadLive(live));
            }

            // Each run's trades reach live at the start of the day after it, as a backtest reading the files gets them
            CollectionAssert.AreEqual(new[] { "20261209 00:00: Jane Doe", "20261210 00:00: John Roe" }, received);
            if (universe)
            {
                // A backtest reads each day's file
                var folder = Path.Combine(_root, "data", "alternative", "quiver", "insidertrading", "universe");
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
        public void SampleFilesReadWithTheReaders()
        {
            var folder = SampleFolder("insidertrading");
            var config = new SubscriptionDataConfig(typeof(QuiverInsiderTrading), Symbol.Create("AAPL", SecurityType.Base, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var rows = 0;
            foreach (var file in Directory.GetFiles(folder, "*.csv"))
            {
                foreach (var line in File.ReadAllLines(file))
                {
                    Assert.IsNotEmpty(((QuiverInsiderTrading)new QuiverInsiderTrading().Reader(config, line, DateTime.Today, false)).Name, line);
                    rows++;
                }
            }
            foreach (var file in Directory.GetFiles(Path.Combine(folder, "universe"), "*.csv"))
            {
                foreach (var line in File.ReadAllLines(file))
                {
                    Assert.IsNotEmpty(((QuiverInsiderTradingUniverse)new QuiverInsiderTradingUniverse().Reader(null, line, DateTime.Today, false)).Name, line);
                    rows++;
                }
            }
            Assert.Greater(rows, 0);
        }

        /// <summary>
        /// The repository's sample files of a dataset
        /// </summary>
        private static string SampleFolder(string dataset)
        {
            var directory = new DirectoryInfo(TestContext.CurrentContext.TestDirectory);
            while (directory != null && !Directory.Exists(Path.Combine(directory.FullName, "output", "alternative", "quiver", dataset)))
            {
                directory = directory.Parent;
            }
            Assert.IsNotNull(directory, "No sample folder");
            return Path.Combine(directory.FullName, "output", "alternative", "quiver", dataset);
        }

        [Test]
        public void WeekendRowsGoToMondaysUniverseFile()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 12, 1, 0, 0));
            var live = CreateLiveEnumerator(true, new DateTime(2026, 12, 12, 1, 0, 0), timeProvider);
            var received = ReadLive(live);
            var uploads = new Dictionary<DateTime, string[]>
            {
                [new(2026, 12, 10)] = [Trade("Jane Doe", "2026-12-10", "2026-12-10T21:00:00.000", "2026-12-10T21:05:00.000")],
                [new(2026, 12, 11)] = [Trade("John Roe", "2026-12-11", "2026-12-11T14:00:00.000", "2026-12-11T14:05:00.000")],
                [new(2026, 12, 12)] = [Trade("Ann Poe", "2026-12-12", "2026-12-12T14:00:00.000", "2026-12-12T14:05:00.000")]
            };

            // Friday's run, then a second one that finds a late upload of Thursday's
            RunWindow("20261212", uploads);
            Publish();
            uploads[new(2026, 12, 10)] = [.. uploads[new(2026, 12, 10)], Trade("Bob Lee", "2026-12-10", "2026-12-10T23:00:00.000", "2026-12-10T23:55:00.000")];
            RunWindow("20261212", uploads);
            Publish();
            // Saturday's run, then Sunday's, which finds Monday's file delivered and leaves its trade to Monday's run
            RunWindow("20261213", uploads);
            Publish();
            RunWindow("20261214", uploads);
            Publish();
            RunWindow("20261215", uploads);
            Publish();
            foreach (var day in new[] { 13, 14, 15 })
            {
                timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, day, 1, 0, 0));
                received.AddRange(ReadLive(live));
            }

            // Ticker rows keep their day; the universe selects Friday's and Saturday's at Monday's start, before the open
            var folder = Path.Combine(_root, "data", "alternative", "quiver", "insidertrading");
            CollectionAssert.AreEqual(new[] { "20261212", "20261213", "20261213", "20261215" }, File.ReadAllLines(Path.Combine(folder, "aapl.csv")).Select(x => x[..8]));
            CollectionAssert.AreEqual(new[] { "20261214.csv", "20261215.csv" }, Directory.GetFiles(Path.Combine(folder, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            CollectionAssert.AreEqual(new[] { "20261214 00:00: Bob Lee, Jane Doe, John Roe", "20261215 00:00: Ann Poe" }, received);
        }

        /// <summary>
        /// A run through the window <see cref="Program"/> fetches, with the configured look-back of 0
        /// </summary>
        private void RunWindow(string availableDate, Dictionary<DateTime, string[]> uploads)
        {
            var date = DateTime.ParseExact(availableDate, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            using var downloader = new QuiverInsiderTradingDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            foreach (var fetched in QuiverInsiderTradingDataDownloader.FetchDates(date.AddDays(-2), 0))
            {
                downloader.AddFetched($"[{string.Join(",", uploads.GetValueOrDefault(fetched) ?? [])}]", fetched);
            }
            Assert.IsTrue(downloader.Flush(date));
            Assert.IsTrue(downloader.ProcessUniverse(date));
        }

        private void Run(string availableDate, params string[] trades)
        {
            var date = DateTime.ParseExact(availableDate, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            using var downloader = new QuiverInsiderTradingDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            downloader.AddFetched($"[{string.Join(",", trades)}]", date.AddDays(-2));
            Assert.IsTrue(downloader.Flush(date));
            Assert.IsTrue(downloader.ProcessUniverse(date));
        }

        private void Deliver(string name, params string[] lines) => File.WriteAllLines(Path.Combine(_processed, name), lines);

        private void AddMapFile(string ticker, string listed)
        {
            using var zip = ZipFile.Open(Path.Combine(_root, "data", "equity", "usa", "map_files", "map_files_20261128.zip"), ZipArchiveMode.Update);
            using var writer = new StreamWriter(zip.CreateEntry($"{ticker}.csv").Open());
            writer.Write($"{listed},{ticker},Q\n20501231,{ticker},Q\n");
        }

        /// <summary>
        /// Moves the run's files where live algorithms and the next run read them
        /// </summary>
        private void Publish()
        {
            var live = Path.Combine(_root, "data", "alternative", "quiver", "insidertrading");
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

        private static string Trade(string name, string date, string fileDate, string uploaded, string ticker = "AAPL") => $$"""
            {"Ticker": "{{ticker}}", "Date": "{{date}}T00:00:00.000", "Name": "{{name}}", "AcquiredDisposedCode": "A",
             "TransactionCode": "P", "Shares": 100, "PricePerShare": 150.25, "SharesOwnedFollowing": 500,
             "fileDate": "{{fileDate}}", "officerTitle": "CEO", "isDirector": false, "isOfficer": true,
             "isTenPercentOwner": false, "isOther": false, "directOrIndirectOwnership": "D", "uploaded": "{{uploaded}}"}
            """;

        /// <summary>
        /// A live reader of the universe, or of AAPL's ticker file
        /// </summary>
        private static IEnumerator<BaseData> CreateLiveEnumerator(bool universe, DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var type = universe ? typeof(QuiverInsiderTradingUniverse) : typeof(QuiverInsiderTrading);
            var symbol = Symbol.Create(universe ? "QuiverInsiderTradingUniverse" : "AAPL", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(type, symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(true, null, security, config, algorithmStart, algorithmStart.AddDays(5));
            return new LiveCustomDataSubscriptionEnumeratorFactory(timeProvider, null).CreateEnumerator(request, new DefaultDataProvider());
        }

        /// <summary>
        /// The data live gets now, each as its end time and the names on its rows
        /// </summary>
        private static List<string> ReadLive(IEnumerator<BaseData> live)
        {
            List<string> received = [];
            while (live.MoveNext() && live.Current != null)
            {
                var selection = (BaseDataCollection)live.Current;
                received.Add($"{selection.EndTime:yyyyMMdd HH:mm}: " +
                    string.Join(", ", selection.Data.Select(x => x is QuiverInsiderTrading trade ? trade.Name : ((QuiverInsiderTradingUniverse)x).Name).OrderBy(x => x)));
            }
            return received;
        }
    }
}
