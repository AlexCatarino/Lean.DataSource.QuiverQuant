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
        private const string DeliveredRow = "20261206,Apple Inc,TAX,Tax reform,50000,20261205";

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
            using (var zip = ZipFile.Open(Path.Combine(mapFiles, "map_files_20261201.zip"), ZipArchiveMode.Create))
            using (var writer = new StreamWriter(zip.CreateEntry("aapl.csv").Open()))
            {
                writer.Write("19980102,aapl,Q\n20501231,aapl,Q\n");
            }

            _dataFolder = Config.Get("data-folder");
            Config.Set("data-folder", Path.Combine(_root, "data"));
            Config.Set("map-file-provider-lookup-date", "20261201");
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
            Deliver(Path.Combine("universe", "20261206.csv"), $"{Sid},AAPL,Apple Inc,TAX,Tax reform,50000,20261205");

            Run("20261212", Record("TAX", "2026-12-05"), Record("TRD", "2026-12-10"));

            CollectionAssert.AreEqual(new[] { DeliveredRow, "20261211,Apple Inc,TRD,Tax reform,50000,20261210" }, Read("aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261212.csv" }, UniverseFiles());
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,Apple Inc,TRD,Tax reform,50000,20261210" }, Read(Path.Combine("universe", "20261212.csv")));
        }

        [Test]
        public void SecondRunOnADayAddsToTheFileTheFirstWrote()
        {
            Run("20261212", Record("TAX", "2026-12-10"));
            Publish();

            Run("20261212", Record("TAX", "2026-12-10"), Record("TRD", "2026-12-10"));

            CollectionAssert.AreEqual(new[]
            {
                $"{Sid},AAPL,Apple Inc,TAX,Tax reform,50000,20261210",
                $"{Sid},AAPL,Apple Inc,TRD,Tax reform,50000,20261210"
            }, Read(Path.Combine("universe", "20261212.csv")));
        }

        [Test]
        public void RunWritesNothingWhenEveryRecordIsDelivered()
        {
            Deliver("aapl.csv", DeliveredRow);

            Run("20261212", Record("TAX", "2026-12-05"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [Test]
        public void ReadersKeepQuiversDate()
        {
            var config = new SubscriptionDataConfig(typeof(QuiverLobbying), Symbol.Create("AAPL", SecurityType.Base, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var record = (QuiverLobbying)new QuiverLobbying().Reader(config, "20261211,Apple Inc,TRD,Tax reform,50000,20261210", new DateTime(2026, 12, 11), false);
            var universe = (QuiverLobbyingUniverse)new QuiverLobbyingUniverse().Reader(null, $"{Sid},AAPL,Apple Inc,TRD,Tax reform,50000,20261210", new DateTime(2026, 12, 12), false);

            Assert.AreEqual(new DateTime(2026, 12, 12), record.EndTime);
            Assert.AreEqual(new DateTime(2026, 12, 10), record.Date);
            Assert.AreEqual(new DateTime(2026, 12, 12), universe.EndTime);
            Assert.AreEqual(new DateTime(2026, 12, 10), universe.Date);
        }

        [Test]
        public void LiveGetsWhatABacktestGetsAndNothingBeforeItWasFetched()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 11, 6, 0, 0));
            var live = CreateLiveEnumerator(new DateTime(2026, 12, 10, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // The day's run, then a second run later that day with another record
            Run("20261212", Record("TAX", "2026-12-10"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 11, 7, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261212", Record("TRD", "2026-12-10"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 11, 15, 30, 0));
            received.AddRange(ReadLive(live));
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 12, 1, 0, 0));
            received.AddRange(ReadLive(live));

            // Both reach live together at the start of the day after the runs, when a backtest gets them
            CollectionAssert.AreEqual(new[] { "20261212 00:00: TAX, TRD" }, received);
        }

        private void Run(string availableDate, params string[] records)
        {
            using var downloader = new QuiverLobbyingDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            downloader.AddFetched($"[{string.Join(",", records)}]");
            var date = DateTime.ParseExact(availableDate, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            Assert.IsTrue(downloader.Flush(date));
            Assert.IsTrue(downloader.ProcessUniverse(date));
        }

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
            $$"""{"Ticker": "AAPL", "Date": "{{date}}", "Client": "Apple Inc", "Issue": "{{issue}}", "SpecificIssue": "Tax reform", "Amount": 50000}""";

        private static IEnumerator<BaseData> CreateLiveEnumerator(DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var symbol = Symbol.Create("QuiverLobbyingUniverse", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(typeof(QuiverLobbyingUniverse), symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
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
                    string.Join(", ", selection.Data.Cast<QuiverLobbyingUniverse>().Select(x => x.Issue).OrderBy(x => x)));
            }
            return received;
        }
    }
}
