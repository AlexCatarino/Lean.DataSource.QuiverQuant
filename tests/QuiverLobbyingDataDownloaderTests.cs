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
    public class QuiverLobbyingDataDownloaderTests
    {
        private const string Sid = "AAPL R735QTJ8XC9X";
        private const string DeliveredRow = "20261203,Apple Inc,TAX,Tax reform,50000,20261202";

        private string _root;
        private string _processed;
        private string _output;
        private string _dataFolder;

        [SetUp]
        public void SetUp()
        {
            _root = Path.Combine(Path.GetTempPath(), "quiver-lobbying-tests-" + Guid.NewGuid().ToString("N"));
            _processed = Path.Combine(_root, "processed", "quiver", "lobbying");
            _output = Path.Combine(_root, "output", "quiver", "lobbying");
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
        public void RunAddsNewRecordsForTheNextDayAndKeepsTheDeliveredRows()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261203.csv"), $"{Sid},AAPL,Apple Inc,TAX,Tax reform,50000,20261202");

            Run("20261209", Record("TAX", "2026-12-02"), Record("TRD", "2026-12-07"));

            CollectionAssert.AreEqual(new[] { DeliveredRow, "20261208,Apple Inc,TRD,Tax reform,50000,20261207" }, Read("aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261209.csv" }, UniverseFiles());
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,Apple Inc,TRD,Tax reform,50000,20261207" }, Read(Path.Combine("universe", "20261209.csv")));
        }

        [Test]
        public void SecondRunOnADayWritesNothingAndTheNextDayAddsItsRecords()
        {
            Run("20261209", Record("TAX", "2026-12-07"));
            Publish();

            // Live may have read the rows dated 20261209 already
            Run("20261209", Record("TAX", "2026-12-07"), Record("TRD", "2026-12-07"));
            CollectionAssert.IsEmpty(UniverseFiles());

            Run("20261210", Record("TAX", "2026-12-07"), Record("TRD", "2026-12-07"));
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,Apple Inc,TRD,Tax reform,50000,20261207" }, Read(Path.Combine("universe", "20261210.csv")));
        }

        [Test]
        public void RetryOverAFailedRunsOutputAddsItsRecords()
        {
            Run("20261209", Record("TAX", "2026-12-07"));
            // The run failed before its universe file was written
            File.Delete(Path.Combine(_output, "universe", "20261209.csv"));

            Run("20261209", Record("TAX", "2026-12-07"));

            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,Apple Inc,TAX,Tax reform,50000,20261207" }, Read(Path.Combine("universe", "20261209.csv")));
            CollectionAssert.AreEqual(new[] { "20261208,Apple Inc,TAX,Tax reform,50000,20261207" }, Read("aapl.csv"));
        }

        [Test]
        public void RunWritesNothingWhenEveryRecordIsDelivered()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261203.csv"), $"{Sid},AAPL,Apple Inc,TAX,Tax reform,50000,20261202");

            Run("20261209", Record("TAX", "2026-12-02"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [Test]
        public void SampleFilesReadWithTheReaders()
        {
            var folder = SampleFolder("lobbying");
            var config = new SubscriptionDataConfig(typeof(QuiverLobbying), Symbol.Create("AAPL", SecurityType.Base, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var rows = 0;
            foreach (var file in Directory.GetFiles(folder, "*.csv"))
            {
                foreach (var line in File.ReadAllLines(file))
                {
                    Assert.AreNotEqual(DateTime.MinValue, ((QuiverLobbying)new QuiverLobbying().Reader(config, line, DateTime.Today, false)).Date, line);
                    rows++;
                }
            }
            foreach (var file in Directory.GetFiles(Path.Combine(folder, "universe"), "*.csv"))
            {
                foreach (var line in File.ReadAllLines(file))
                {
                    Assert.AreNotEqual(DateTime.MinValue, ((QuiverLobbyingUniverse)new QuiverLobbyingUniverse().Reader(null, line, DateTime.Today, false)).Date, line);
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
        public void ReadersKeepQuiversDate()
        {
            var config = new SubscriptionDataConfig(typeof(QuiverLobbying), Symbol.Create("AAPL", SecurityType.Base, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var record = (QuiverLobbying)new QuiverLobbying().Reader(config, "20261208,Apple Inc,TRD,Tax reform,50000,20261207", new DateTime(2026, 12, 8), false);
            var universe = (QuiverLobbyingUniverse)new QuiverLobbyingUniverse().Reader(null, $"{Sid},AAPL,Apple Inc,TRD,Tax reform,50000,20261207", new DateTime(2026, 12, 9), false);

            Assert.AreEqual(new DateTime(2026, 12, 9), record.EndTime);
            Assert.AreEqual(new DateTime(2026, 12, 7), record.Date);
            Assert.AreEqual(new DateTime(2026, 12, 9), universe.EndTime);
            Assert.AreEqual(new DateTime(2026, 12, 7), universe.Date);
        }

        [TestCase(true)]
        [TestCase(false)]
        public void LiveGetsWhatABacktestGetsAndNothingBeforeItWasFetched(bool universe)
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 8, 6, 0, 0));
            var live = CreateLiveEnumerator(universe, new DateTime(2026, 12, 7, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // The day's run, a second run later that day with another record, then the next day's run
            Run("20261209", Record("TAX", "2026-12-07"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 7, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261209", Record("TRD", "2026-12-07"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 15, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261210", Record("TRD", "2026-12-07"));
            Publish();
            foreach (var time in new[] { new DateTime(2026, 12, 9, 7, 30, 0), new DateTime(2026, 12, 10, 1, 0, 0) })
            {
                timeProvider.SetCurrentTimeUtc(time);
                received.AddRange(ReadLive(live));
            }

            // Each run's records reach live at the start of the day after it, as a backtest reading the files gets them
            CollectionAssert.AreEqual(new[] { "20261209 00:00: TAX", "20261210 00:00: TRD" }, received);
            if (universe)
            {
                // A backtest reads each day's file
                var folder = Path.Combine(_root, "data", "alternative", "quiver", "lobbying", "universe");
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
            var records = new Dictionary<DateTime, string[]>
            {
                [new(2026, 12, 10)] = [Record("TAX", "2026-12-10")],
                [new(2026, 12, 11)] = [Record("TRD", "2026-12-11")],
                [new(2026, 12, 12)] = [Record("ENV", "2026-12-12")]
            };

            // Friday's run, then a second one that finds a late record of Thursday's
            RunWindow("20261212", records);
            Publish();
            records[new(2026, 12, 10)] = [.. records[new(2026, 12, 10)], Record("LBR", "2026-12-10")];
            RunWindow("20261212", records);
            Publish();
            // Saturday's run, Sunday's, which adds its record to Monday's file before live reads it, then Monday's
            RunWindow("20261213", records);
            Publish();
            RunWindow("20261214", records);
            Publish();
            RunWindow("20261215", records);
            Publish();
            foreach (var day in new[] { 13, 14, 15 })
            {
                timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, day, 1, 0, 0));
                received.AddRange(ReadLive(live));
            }

            // Ticker rows keep their day; the universe selects Friday's and Saturday's at Monday's start, before the open
            var folder = Path.Combine(_root, "data", "alternative", "quiver", "lobbying");
            CollectionAssert.AreEqual(new[] { "20261211", "20261212", "20261212", "20261213" }, File.ReadAllLines(Path.Combine(folder, "aapl.csv")).Select(x => x[..8]));
            CollectionAssert.AreEqual(new[] { "20261214.csv" }, Directory.GetFiles(Path.Combine(folder, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            CollectionAssert.AreEqual(new[] { "20261214 00:00: ENV, LBR, TAX, TRD" }, received);
        }

        [Test]
        public void LineBreaksInTheTextFieldsStayOnOneRow()
        {
            Run("20261209", Record("T\\r\\nAX", "2026-12-07").Replace("Apple Inc", "Apple\\rInc").Replace("Tax reform", "Tax\\nreform"));

            CollectionAssert.AreEqual(new[] { "20261208,Apple Inc,T  AX,Tax reform,50000,20261207" }, Read("aapl.csv"));
        }

        [Test]
        public void RecordIsMappedOnItsDateNotOnItsPublication()
        {
            // OLDCO traded as REUS until 12-08; another company lists as REUS on 12-09
            AddMapFile("oldco", "19980102,oldco", "20261130,oldco", "20261208,reus");
            AddMapFile("reus", "20261209,reus", "20501231,reus");

            Run("20261210", Record("TAX", "2026-12-07").Replace("AAPL", "REUS"), Record("TRD", "2026-12-09").Replace("AAPL", "REUS"));

            var universe = Read(Path.Combine("universe", "20261210.csv"));
            StringAssert.StartsWith("OLDCO ", universe.Single(x => x.Contains(",TAX,")));
            StringAssert.StartsWith("REUS ", universe.Single(x => x.Contains(",TRD,")));
        }

        [Test]
        public void RenamedCompanysRecordIsDeliveredOncePastTheWindow()
        {
            // LRAD becomes GNSS on 10-23, the day after the record's ticker row
            AddMapFile("lrad", "19980102,lrad", "20191022,lrad", "20501231,gnss");
            Run("20191023", Record("DEF", "2019-10-21").Replace("AAPL", "LRAD"));
            StringAssert.StartsWith("20191022,", Read("lrad.csv").Single());
            StringAssert.StartsWith("LRAD R735QTJ8XC9X,GNSS,", Read(Path.Combine("universe", "20191023.csv")).Single());
            Publish();

            RunDaily("20191024", "20191215");
            Assert.IsFalse(File.Exists(Path.Combine(_processed, "gnss.csv")));
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains(",DEF,")));
        }

        [Test]
        public void ReusedTickersRecordStaysTheOldCompanysPastTheWindow()
        {
            // Chubb traded as CB until 01-14; ACE takes CB on 01-15
            AddMapFile("cb", "19980102,cb", "20160114,cb");
            AddMapFile("ace", "19980102,ace", "20160114,ace", "20501231,cb");
            Run("20160116", Record("INS", "2016-01-14").Replace("AAPL", "CB"));
            CollectionAssert.IsEmpty(Directory.GetFiles(_output, "*.csv").Where(x => !x.EndsWith(QuiverDeliveryQueue.PendingFileName)));
            StringAssert.StartsWith("CB R735QTJ8XC9X,CB,", Read(Path.Combine("universe", "20160118.csv")).Single());
            Publish();

            RunDaily("20160117", "20160310");
            Assert.IsFalse(File.Exists(Path.Combine(_processed, "cb.csv")));
            CollectionAssert.AreEqual(new[] { "CB R735QTJ8XC9X" }, DeliveredUniverse().Where(x => x.Contains(",INS,")).Select(x => x.Split(',')[0]));
        }

        [Test]
        public void RenamedCompanysRecordGoesToTheFileItsSubscriptionReadsOnDelivery()
        {
            // CEIX is renamed CNR on 01-16, after the filing and before the delivery
            AddMapFile("cnr", "19980102,ceix", "20250115,ceix", "20501231,cnr");
            var record = Record("ENV", "2025-01-15").Replace("AAPL", "CEIX");

            Run("20250117", record);
            CollectionAssert.AreEqual(new[] { "20250116,Apple Inc,ENV,Tax reform,50000,20250115" }, Read("cnr.csv"));
            Assert.IsFalse(File.Exists(Path.Combine(_output, "ceix.csv")));
            StringAssert.StartsWith("CEIX R735QTJ8XC9X,CNR,", Read(Path.Combine("universe", "20250117.csv")).Single());
            Publish();

            // A subscription to the company reads its ticker of the day
            var equity = new Symbol(SecurityIdentifier.GenerateEquity(new DateTime(1998, 1, 2), "CEIX", Market.USA), "CNR");
            var config = new SubscriptionDataConfig(typeof(QuiverLobbyings), Symbol.CreateBase(typeof(QuiverLobbyings), equity, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var source = new QuiverLobbyings().GetSource(config, new DateTime(2025, 1, 16), false).Source;
            Assert.AreEqual(1, File.ReadAllLines(source).Length);

            // A refetch finds it delivered under the new ticker
            Run("20250118", record);
            CollectionAssert.IsEmpty(Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories).Where(x => !x.EndsWith(QuiverDeliveryQueue.PendingFileName)));
            CollectionAssert.IsEmpty(Read(QuiverDeliveryQueue.PendingFileName));
        }

        [Test]
        public void FailedProcessingDateFailsTheRun()
        {
            using var downloader = new FailingDownloader(this, new DateTime(2026, 12, 8));

            Assert.IsFalse(downloader.RunWindow(new DateTime(2026, 12, 8), 0, () => new DateTime(2026, 12, 9)));
            Assert.AreEqual(1, Read("aapl.csv").Length);
        }

        [Test]
        public void EmptyResponseForTheProcessingDateIsNoFailure()
        {
            using var downloader = new FailingDownloader(this, DateTime.MinValue);

            Assert.IsTrue(downloader.RunWindow(new DateTime(2026, 12, 8), 0, () => new DateTime(2026, 12, 9)));
        }

        /// <summary>
        /// Answers the window from memory: a record on 12-07, empty responses on the other days, a failed request on <paramref name="failing"/>
        /// </summary>
        private class FailingDownloader(QuiverLobbyingDataDownloaderTests tests, DateTime failing)
            : QuiverLobbyingDataDownloader(Path.Combine(tests._root, "output"), Path.Combine(tests._root, "processed"), "token")
        {
            public override bool Run(DateTime processDate)
            {
                if (processDate == failing)
                {
                    return false;
                }
                AddFetched(processDate == new DateTime(2026, 12, 7) ? $"[{Record("TAX", "2026-12-07")}]" : "[]");
                return true;
            }
        }

        private void AddMapFile(string ticker, params string[] rows)
        {
            using var zip = ZipFile.Open(Path.Combine(_root, "data", "equity", "usa", "map_files", "map_files_20261128.zip"), ZipArchiveMode.Update);
            using var writer = new StreamWriter(zip.CreateEntry($"{ticker}.csv").Open());
            writer.Write(string.Concat(rows.Select(x => $"{x},Q\n")));
        }

        private QuiverLobbyingDataDownloader Downloader() => new(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");

        /// <summary>
        /// A run through the window the processing fetches, with the configured look-back of 0
        /// </summary>
        private void RunWindow(string availableDate, Dictionary<DateTime, string[]> records)
        {
            using var downloader = Downloader();
            var date = DateTime.ParseExact(availableDate, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            foreach (var fetched in QuiverLobbyingDataDownloader.FetchDates(date.AddDays(-2), 0))
            {
                downloader.AddFetched($"[{string.Join(",", records.GetValueOrDefault(fetched) ?? [])}]");
            }
            Assert.IsTrue(downloader.Flush(date));
        }

        private void Run(string availableDate, params string[] records)
        {
            using var downloader = Downloader();
            downloader.AddFetched($"[{string.Join(",", records)}]");
            var date = DateTime.ParseExact(availableDate, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            Assert.IsTrue(downloader.Flush(date));
        }

        /// <summary>
        /// Daily runs, each published, whose response has only an unrelated record
        /// </summary>
        private void RunDaily(string first, string last)
        {
            var end = DateTime.ParseExact(last, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            for (var date = DateTime.ParseExact(first, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture); date <= end; date = date.AddDays(1))
            {
                Run($"{date:yyyyMMdd}", Record("UNR", $"{date.AddDays(-2):yyyy-MM-dd}").Replace("AAPL", "UWHR"));
                Publish();
            }
        }

        private string[] DeliveredUniverse() => Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).ToArray();

        private void Deliver(string name, params string[] lines) => File.WriteAllLines(Path.Combine(_processed, name), lines);

        /// <summary>
        /// Moves the run's files where live algorithms and the next run read them
        /// </summary>
        private void Publish()
        {
            var live = Path.Combine(_root, "data", "alternative", "quiver", "lobbying");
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

        private static string Record(string issue, string date) =>
            $$"""{"Ticker": "AAPL", "Date": "{{date}}", "Client": "Apple Inc", "Issue": "{{issue}}", "Specific_Issue": "Tax reform", "Amount": 50000}""";

        /// <summary>
        /// A live reader of the universe, or of AAPL's ticker file
        /// </summary>
        private static IEnumerator<BaseData> CreateLiveEnumerator(bool universe, DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var type = universe ? typeof(QuiverLobbyingUniverse) : typeof(QuiverLobbyings);
            var symbol = Symbol.Create(universe ? "QuiverLobbyingUniverse" : "AAPL", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(type, symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(true, null, security, config, algorithmStart, algorithmStart.AddDays(5));
            return new LiveCustomDataSubscriptionEnumeratorFactory(timeProvider, null).CreateEnumerator(request, new DefaultDataProvider());
        }

        /// <summary>
        /// The selections live gets now, each as its end time and the issues on its rows
        /// </summary>
        private static List<string> ReadLive(IEnumerator<BaseData> live)
        {
            List<string> received = [];
            while (live.MoveNext() && live.Current != null)
            {
                var selection = (BaseDataCollection)live.Current;
                received.Add($"{selection.EndTime:yyyyMMdd HH:mm}: " +
                    string.Join(", ", selection.Data.Select(x => x is QuiverLobbying record ? record.Issue : ((QuiverLobbyingUniverse)x).Issue).OrderBy(x => x)));
            }
            return received;
        }
    }
}
