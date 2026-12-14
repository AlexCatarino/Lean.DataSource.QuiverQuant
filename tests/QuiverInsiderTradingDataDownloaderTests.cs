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
        // An earlier version's row: the filing time left out because it was on the upload day
        private const string DeliveredRow = "20261209,,20261208,P,150.25,100,500,A,D,Jane Doe,CEO,F,T,F,F";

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
        public void RunAddsNewTradesForTheNextDayAndKeepsTheDeliveredRows()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261209.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");

            // The delivered trade, now with its filing time, and a new one
            Run("20261212", Trade("Jane Doe", "2026-12-08", "2026-12-09T15:30:00.000", "2026-12-09T15:35:00.000"),
                Trade("John Roe", "2026-12-10", "2026-12-10T23:57:13.000", "2026-12-11T00:00:09.252"));

            var lines = Read("aapl.csv");
            Assert.AreEqual(2, lines.Length);
            Assert.AreEqual(DeliveredRow, lines[0]);
            StringAssert.StartsWith("20261212,20261210235713,20261210,P,", lines[1]);
            StringAssert.Contains(",John Roe,", lines[1]);
            CollectionAssert.AreEqual(new[] { "20261212.csv" }, UniverseFiles());
            var universe = Read(Path.Combine("universe", "20261212.csv"));
            Assert.AreEqual(1, universe.Length);
            Assert.AreEqual($"{Sid},AAPL,{lines[1][9..]}", universe[0]);
        }

        [Test]
        public void SecondRunOnADayAddsToTheFileTheFirstWrote()
        {
            Run("20261212", Trade("Jane Doe", "2026-12-10", "2026-12-10T21:00:00.000", "2026-12-10T21:05:00.000"));
            Publish();

            Run("20261212", Trade("Jane Doe", "2026-12-10", "2026-12-10T21:00:00.000", "2026-12-10T21:05:00.000"),
                Trade("John Roe", "2026-12-11", "2026-12-11T14:00:00.000", "2026-12-11T14:05:00.000"));

            var universe = Read(Path.Combine("universe", "20261212.csv"));
            Assert.AreEqual(2, universe.Length);
            Assert.IsTrue(universe.Any(x => x.Contains(",Jane Doe,")) && universe.Any(x => x.Contains(",John Roe,")));
        }

        [Test]
        public void RunWritesNothingWhenEveryTradeIsDelivered()
        {
            Deliver("aapl.csv", DeliveredRow);

            Run("20261212", Trade("Jane Doe", "2026-12-08", "2026-12-09T15:30:00.000", "2026-12-09T15:35:00.000"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [Test]
        public void LiveGetsWhatABacktestGetsAndNothingBeforeItWasFetched()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 11, 6, 0, 0));
            var live = CreateLiveEnumerator(new DateTime(2026, 12, 10, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // The day's run at 07:10 UTC, then a second run at 15:00 with a trade filed in between
            Run("20261212", Trade("Jane Doe", "2026-12-10", "2026-12-10T21:00:00.000", "2026-12-10T21:05:00.000"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 11, 7, 30, 0));
            received.AddRange(ReadLive(live));
            Run("20261212", Trade("John Roe", "2026-12-11", "2026-12-11T14:00:00.000", "2026-12-11T14:05:00.000"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 11, 15, 30, 0));
            received.AddRange(ReadLive(live));
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 12, 1, 0, 0));
            received.AddRange(ReadLive(live));

            // Both reach live together at the start of the day after the runs, when a backtest gets them
            CollectionAssert.AreEqual(new[] { "20261212 00:00: Jane Doe, John Roe" }, received);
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

        private static string Trade(string name, string date, string fileDate, string uploaded) => $$"""
            {"Ticker": "AAPL", "Date": "{{date}}T00:00:00.000", "Name": "{{name}}", "AcquiredDisposedCode": "A",
             "TransactionCode": "P", "Shares": 100, "PricePerShare": 150.25, "SharesOwnedFollowing": 500,
             "fileDate": "{{fileDate}}", "officerTitle": "CEO", "isDirector": false, "isOfficer": true,
             "isTenPercentOwner": false, "isOther": false, "directOrIndirectOwnership": "D", "uploaded": "{{uploaded}}"}
            """;

        private static IEnumerator<BaseData> CreateLiveEnumerator(DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var symbol = Symbol.Create("QuiverInsiderTradingUniverse", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(typeof(QuiverInsiderTradingUniverse), symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(true, null, security, config, algorithmStart, algorithmStart.AddDays(5));
            return new LiveCustomDataSubscriptionEnumeratorFactory(timeProvider, null).CreateEnumerator(request, new DefaultDataProvider());
        }

        /// <summary>
        /// The selections live gets now, each as its end time and the names on its rows
        /// </summary>
        private static List<string> ReadLive(IEnumerator<BaseData> live)
        {
            List<string> received = [];
            while (live.MoveNext() && live.Current != null)
            {
                var selection = (BaseDataCollection)live.Current;
                received.Add($"{selection.EndTime:yyyyMMdd HH:mm}: " +
                    string.Join(", ", selection.Data.Cast<QuiverInsiderTradingUniverse>().Select(x => x.Name).OrderBy(x => x)));
            }
            return received;
        }
    }
}
