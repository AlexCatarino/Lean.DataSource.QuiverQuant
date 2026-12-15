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
using QuantConnect.DataSource;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Lean.Engine.DataFeeds.Enumerators.Factories;
using QuantConnect.Securities;

namespace QuantConnect.DataLibrary.Tests
{
    [TestFixture]
    public class QuiverGovernmentContractsDataDownloaderTests
    {
        private const string Sid = "AAPL R735QTJ8XC9X";
        private const string DeliveredRow = "20261205,Widgets,DOD,1500,20261202";

        private string _root;
        private string _processed;
        private string _output;
        private string _dataFolder;

        [SetUp]
        public void SetUp()
        {
            _root = Path.Combine(Path.GetTempPath(), "quiver-govcontracts-tests-" + Guid.NewGuid().ToString("N"));
            _processed = Path.Combine(_root, "data", "alternative", "quiver", "governmentcontracts");
            _output = Path.Combine(_root, "output", "alternative", "quiver", "governmentcontracts");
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
            Config.Set("temp-output-directory", Path.Combine(_root, "output"));
            Config.Set("map-file-provider-lookup-date", "20261128");
            Globals.Reset();
        }

        [TearDown]
        public void TearDown()
        {
            Config.Set("data-folder", _dataFolder);
            Config.Set("temp-output-directory", string.Empty);
            Config.Set("map-file-provider-lookup-date", string.Empty);
            Globals.Reset();
            Directory.Delete(_root, true);
        }

        [Test]
        public void RunFilesNewContractsUnderItsDayAndKeepsTheDeliveredRows()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261204.csv"), $"{Sid},AAPL,Widgets,DOD,1500,20261202");

            // The window reaches back to the delivered contract's universe file
            Run("20261208", "20261202", Contract("Widgets", "2026-12-02"), Contract("Gadgets", "2026-11-28"));

            CollectionAssert.AreEqual(new[] { DeliveredRow, "20261209,Gadgets,DOD,1500,20261128" }, Read("aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261208.csv" }, UniverseFiles());
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,Gadgets,DOD,1500,20261128" }, Read(Path.Combine("universe", "20261208.csv")));
        }

        [Test]
        public void CatchUpRunOnADayWritesNothingAndTheNextDayAddsItsContracts()
        {
            Run("20261208", "20261207", Contract("Widgets", "2026-12-02"));
            Publish();

            // A catch-up run for a missed date, after the day's own run: live may have read the day's rows
            Run("20261208", "20261206", Contract("Gadgets", "2026-11-28"));
            CollectionAssert.IsEmpty(UniverseFiles());

            // The next day's run fetches that date again inside its window
            Run("20261209", "20261206", Contract("Gadgets", "2026-11-28"));
            CollectionAssert.AreEqual(new[] { "20261210,Gadgets,DOD,1500,20261128" }, Read("aapl.csv").Skip(1));
            CollectionAssert.AreEqual(new[] { "20261209.csv" }, UniverseFiles());
        }

        [Test]
        public void RetryOverAFailedRunsOutputAddsItsContracts()
        {
            Run("20261208", "20261207", Contract("Widgets", "2026-12-02"));
            // The run failed before its universe file was written
            File.Delete(Path.Combine(_output, "universe", "20261208.csv"));

            Run("20261208", "20261207", Contract("Widgets", "2026-12-02"));

            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,Widgets,DOD,1500,20261202" }, Read(Path.Combine("universe", "20261208.csv")));
            CollectionAssert.AreEqual(new[] { "20261209,Widgets,DOD,1500,20261202" }, Read("aapl.csv"));
        }

        [Test]
        public void RunWritesNothingWhenEveryContractIsDelivered()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,Widgets,DOD,1500,20261202");

            Run("20261208", "20261207", Contract("Widgets", "2026-12-02"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [Test]
        public void SampleFilesReadWithTheReaders()
        {
            var folder = SampleFolder("governmentcontracts");
            var config = new SubscriptionDataConfig(typeof(QuiverGovernmentContract), Symbol.Create("AAPL", SecurityType.Base, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var rows = 0;
            foreach (var file in Directory.GetFiles(folder, "*.csv"))
            {
                foreach (var line in File.ReadAllLines(file))
                {
                    Assert.AreNotEqual(DateTime.MinValue, ((QuiverGovernmentContract)new QuiverGovernmentContract().Reader(config, line, DateTime.Today, false)).ActionDate, line);
                    rows++;
                }
            }
            foreach (var file in Directory.GetFiles(Path.Combine(folder, "universe"), "*.csv"))
            {
                foreach (var line in File.ReadAllLines(file))
                {
                    Assert.AreNotEqual(DateTime.MinValue, ((QuiverGovernmentContractUniverse)new QuiverGovernmentContractUniverse().Reader(null, line, DateTime.Today, false)).ActionDate, line);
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
        public void ReadersKeepTheActionDate()
        {
            var config = new SubscriptionDataConfig(typeof(QuiverGovernmentContract), Symbol.Create("AAPL", SecurityType.Base, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var contract = (QuiverGovernmentContract)new QuiverGovernmentContract().Reader(config, "20261209,Gadgets,DOD,1500,20261128", new DateTime(2026, 12, 9), false);
            var universe = (QuiverGovernmentContractUniverse)new QuiverGovernmentContractUniverse().Reader(null, $"{Sid},AAPL,Gadgets,DOD,1500,20261128", new DateTime(2026, 12, 8), false);

            Assert.AreEqual(new DateTime(2026, 12, 9), contract.EndTime);
            Assert.AreEqual(new DateTime(2026, 11, 28), contract.ActionDate);
            Assert.AreEqual(new DateTime(2026, 12, 9), universe.EndTime);
            Assert.AreEqual(new DateTime(2026, 11, 28), universe.ActionDate);
        }

        [TestCase(true)]
        [TestCase(false)]
        public void LiveGetsWhatABacktestGetsAndNothingBeforeItWasFetched(bool universe)
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 8, 6, 0, 0));
            var live = CreateLiveEnumerator(universe, new DateTime(2026, 12, 7, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // The day's run, a second run later that day with another contract, then the next day's run
            Run("20261208", "20261207", Contract("Widgets", "2026-12-02"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 7, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261208", "20261207", Contract("Gadgets", "2026-11-28"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 15, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261209", "20261207", Contract("Gadgets", "2026-11-28"));
            Publish();
            foreach (var time in new[] { new DateTime(2026, 12, 9, 7, 30, 0), new DateTime(2026, 12, 10, 1, 0, 0) })
            {
                timeProvider.SetCurrentTimeUtc(time);
                received.AddRange(ReadLive(live));
            }

            // Each run's contracts reach live at the end of its day, as a backtest reading the files gets them
            CollectionAssert.AreEqual(new[] { "20261209 00:00: Widgets", "20261210 00:00: Gadgets" }, received);
            if (universe)
            {
                // A backtest reads each day's file
                CollectionAssert.AreEqual(new[] { "20261208.csv", "20261209.csv" },
                    Directory.GetFiles(Path.Combine(_processed, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            }
            else
            {
                // A backtest reads the whole ticker file, as a reader started now does
                var backtest = CreateLiveEnumerator(false, new DateTime(2026, 12, 7, 12, 0, 0), new ManualTimeProvider(new DateTime(2026, 12, 10, 1, 0, 0)));
                CollectionAssert.AreEqual(received, ReadLive(backtest));
            }
        }

        [Test]
        public void WeekendRowsGoToTheFileSelectedAtMondaysStart()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 11, 1, 0, 0));
            var live = CreateLiveEnumerator(true, new DateTime(2026, 12, 11, 1, 0, 0), timeProvider);
            var received = ReadLive(live);
            var contracts = new Dictionary<DateTime, string[]>
            {
                [new(2026, 12, 10)] = [Contract("Widgets", "2026-12-10")],
                [new(2026, 12, 11)] = [Contract("Gadgets", "2026-12-11")],
                [new(2026, 12, 12)] = [Contract("Gizmos", "2026-12-12")]
            };

            // Friday's run, then a second one that finds a late contract of Thursday's
            RunWindow("20261211", contracts);
            Publish();
            contracts[new(2026, 12, 10)] = [.. contracts[new(2026, 12, 10)], Contract("Doohickeys", "2026-12-10")];
            RunWindow("20261211", contracts);
            Publish();
            // Saturday's run, then Sunday's, which finds Sunday's file delivered and leaves its contract to Monday's run
            RunWindow("20261212", contracts);
            Publish();
            RunWindow("20261213", contracts);
            Publish();
            RunWindow("20261214", contracts);
            Publish();
            foreach (var day in new[] { 12, 13, 14, 15 })
            {
                timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, day, 1, 0, 0));
                received.AddRange(ReadLive(live));
            }

            // Ticker rows keep their day; the universe selects Friday's and Saturday's at Monday's start, before the open
            CollectionAssert.AreEqual(new[] { "20261212", "20261213", "20261213", "20261215" }, File.ReadAllLines(Path.Combine(_processed, "aapl.csv")).Select(x => x[..8]));
            CollectionAssert.AreEqual(new[] { "20261213.csv", "20261214.csv" },
                Directory.GetFiles(Path.Combine(_processed, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            CollectionAssert.AreEqual(new[] { "20261214 00:00: Doohickeys, Gadgets, Widgets", "20261215 00:00: Gizmos" }, received);
        }

        [Test]
        public void UnmappedTickerKeepsGettingItsTickerFile()
        {
            Run("20261208", "20261207", Contract("Widgets", "2026-12-07").Replace("AAPL", "UWHR"));
            Publish();
            Run("20261209", "20261208", Contract("Gadgets", "2026-12-08").Replace("AAPL", "UWHR"));

            CollectionAssert.AreEqual(new[] { "20261209", "20261210" }, Read("uwhr.csv").Select(x => x[..8]));
            CollectionAssert.IsEmpty(UniverseFiles());
            CollectionAssert.IsEmpty(Directory.GetFiles(_processed, "*.csv", SearchOption.AllDirectories).Where(x => x.Contains("universe")));
        }

        /// <summary>
        /// A run through the window the processing fetches, with the configured look-back of 0
        /// </summary>
        private void RunWindow(string today, Dictionary<DateTime, string[]> contracts)
        {
            using var downloader = new QuiverGovernmentContractDownloader();
            foreach (var fetched in QuiverGovernmentContractDownloader.FetchDates(Parse(today).AddDays(-1), 0))
            {
                downloader.AddFetched($"[{string.Join(",", contracts.GetValueOrDefault(fetched) ?? [])}]", fetched);
            }
            Assert.IsTrue(downloader.Flush(Parse(today)));
            Assert.IsTrue(downloader.ProcessUniverse(Parse(today)));
        }

        private void Run(string today, string fetchedFor, params string[] contracts)
        {
            using var downloader = new QuiverGovernmentContractDownloader();
            downloader.AddFetched($"[{string.Join(",", contracts)}]", Parse(fetchedFor));
            Assert.IsTrue(downloader.Flush(Parse(today)));
            Assert.IsTrue(downloader.ProcessUniverse(Parse(today)));
        }

        private static DateTime Parse(string date) => DateTime.ParseExact(date, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);

        private void Deliver(string name, params string[] lines) => File.WriteAllLines(Path.Combine(_processed, name), lines);

        /// <summary>
        /// Moves the run's files to the data folder, where live algorithms and the next run read them
        /// </summary>
        private void Publish()
        {
            foreach (var path in Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories))
            {
                var target = Path.Combine(_processed, Path.GetRelativePath(_output, path));
                Directory.CreateDirectory(Path.GetDirectoryName(target));
                File.Move(path, target, true);
            }
        }

        private string[] Read(string name) => File.ReadAllLines(Path.Combine(_output, name));

        private string[] UniverseFiles()
        {
            var universe = Path.Combine(_output, "universe");
            return Directory.Exists(universe) ? Directory.GetFiles(universe).Select(Path.GetFileName).OrderBy(x => x).ToArray() : [];
        }

        private static string Contract(string description, string actionDate) =>
            $$"""{"Ticker": "AAPL", "Description": "{{description}}", "Agency": "DOD", "Amount": 1500, "action_date": "{{actionDate}}"}""";

        /// <summary>
        /// A live reader of the universe, or of AAPL's ticker file
        /// </summary>
        private static IEnumerator<BaseData> CreateLiveEnumerator(bool universe, DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var type = universe ? typeof(QuiverGovernmentContractUniverse) : typeof(QuiverGovernmentContract);
            var symbol = Symbol.Create(universe ? "QuiverGovernmentContractUniverse" : "AAPL", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(type, symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(true, null, security, config, algorithmStart, algorithmStart.AddDays(5));
            return new LiveCustomDataSubscriptionEnumeratorFactory(timeProvider, null).CreateEnumerator(request, new DefaultDataProvider());
        }

        /// <summary>
        /// The selections live gets now, each as its end time and the descriptions on its rows
        /// </summary>
        private static List<string> ReadLive(IEnumerator<BaseData> live)
        {
            List<string> received = [];
            while (live.MoveNext() && live.Current != null)
            {
                var selection = (BaseDataCollection)live.Current;
                received.Add($"{selection.EndTime:yyyyMMdd HH:mm}: " +
                    string.Join(", ", selection.Data.Select(x => x is QuiverGovernmentContract contract ? contract.Description : ((QuiverGovernmentContractUniverse)x).Description).OrderBy(x => x)));
            }
            return received;
        }
    }
}
