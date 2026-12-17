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
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            Publish();

            Run("20261210", trades);
            var universe = Read(Path.Combine("universe", "20261210.csv"));
            Assert.AreEqual(1, universe.Length);
            StringAssert.Contains(",John Roe,", universe[0]);
        }

        [Test]
        public void SecondRunsLateTradeIsPublishedByTheNextRunAfterItLeftTheWindow()
        {
            Run("20261209", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000"));
            Publish();
            Run("20261209", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000"),
                Trade("John Roe", "2026-12-01", "2026-12-01T14:00:00.000", "2026-12-01T14:05:00.000"));
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            Publish();

            // The next run's response no longer has the late trade
            Run("20261210", Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
            CollectionAssert.AreEqual(new[] { "20261209", "20261210" }, Read("aapl.csv").Select(x => x[..8]));
            StringAssert.Contains(",John Roe,", Read("aapl.csv")[1]);
            Assert.AreEqual(1, Read(Path.Combine("universe", "20261210.csv")).Count(x => x.Contains(",John Roe,")));
            Publish();

            // Both outputs have it
            Run("20261211", Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            Assert.IsFalse(File.Exists(Path.Combine(_output, "universe", "20261211.csv")));
        }

        [Test]
        public void UnmappedTickerReachesTheUniverseOnceItMapsAfterItLeftTheWindow()
        {
            Run("20261209", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000", "NEWC"));
            StringAssert.StartsWith("20261209,", Read("newc.csv").Single());
            CollectionAssert.IsEmpty(UniverseFiles());
            Publish();

            // Its map arrives when the response no longer has the trade
            AddMapFile("newc", "20261201");
            Run("20261222", Trade("Ann Poe", "2026-12-18", "2026-12-18T21:00:00.000", "2026-12-18T21:05:00.000"));

            // The ticker file keeps the row of its day; the universe gets it with this run's day
            Assert.IsFalse(File.Exists(Path.Combine(_output, "newc.csv")));
            StringAssert.Contains(",NEWC,", Read(Path.Combine("universe", "20261222.csv")).Single(x => x.Contains("Jane Doe")));
        }

        [Test]
        public void TickerIsMappedOnItsUploadNotOnItsDelivery()
        {
            // OLDCO traded as REUS until 12-08; another company lists as REUS on 12-09
            AddMapFile("oldco", "19980102", "20261130,oldco", "20261208,reus");
            AddMapFile("reus", "20261209");

            Run("20261210", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000", "REUS"),
                Trade("John Roe", "2026-12-09", "2026-12-09T21:00:00.000", "2026-12-09T21:05:00.000", "REUS"));

            var universe = Read(Path.Combine("universe", "20261210.csv"));
            StringAssert.StartsWith("OLDCO ", universe.Single(x => x.Contains("Jane Doe")));
            StringAssert.StartsWith("REUS ", universe.Single(x => x.Contains("John Roe")));
            // OLDCO is delisted: no subscription reads a file for it, and REUS's is another company's
            StringAssert.Contains(",John Roe,", Read("reus.csv").Single());
            Publish();

            // Past the fetch window and the reconciliation, the universe-only row stays the old company's alone
            RunDaily("20261211", "20270120");
            Assert.AreEqual(1, Delivered("reus.csv").Length);
            CollectionAssert.AreEqual(new[] { "OLDCO " }, DeliveredUniverse().Where(x => x.Contains("Jane Doe")).Select(x => x[..6]));
        }

        [Test]
        public void TickerARenamedCompanyLeftMonthsAgoIsUnmapped()
        {
            // BK became BNY on 05-22; the next company to use BK may not have a map file yet
            AddMapFileRows("bk", "19980102,bk", "20260521,bk", "20501231,bny");
            Run("20261020", Trade("Jane Doe", "2026-10-16", "2026-10-19T21:00:00.000", "2026-10-19T21:05:00.000", "BK"));

            CollectionAssert.IsEmpty(UniverseFiles());
            StringAssert.StartsWith("20261020,", Read("bk.csv").Single());
            Assert.IsFalse(File.Exists(Path.Combine(_output, "bny.csv")));
        }

        [Test]
        public void TickerAnotherCompanyTakesLaterNamesTheCompanyThatJustLeftIt()
        {
            // Barnes traded as B until its 2025-01-27 merger; Barrick, GOLD then, takes B on 05-09
            AddMapFileRows("b", "19980102,b", "20250127,b");
            AddMapFileRows("abx", "19980102,abx", "20190101,abx", "20250508,gold", "20501231,b");
            Run("20250131", Trade("Jane Doe", "2025-01-27", "2025-01-30T21:00:00.000", "2025-01-30T21:05:00.000", "B"));

            StringAssert.StartsWith("B R735QTJ8XC9X,B,", Read(Path.Combine("universe", "20250131.csv")).Single());
            CollectionAssert.IsEmpty(Directory.GetFiles(_output, "*.csv").Select(Path.GetFileName).Where(x => !x.StartsWith('_')));
            Publish();

            RunDaily("20250201", "20250310");
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains("Jane Doe")));
            Assert.IsFalse(File.Exists(Path.Combine(_processed, "gold.csv")));
        }

        [Test]
        public void RenameTheMapsLearnAfterTheFirstRunReachesTheSubscriptionOnce()
        {
            // The first run's maps do not know LAB becomes TRLN on 12-09 yet
            AddMapFile("lab", "19980102");
            string[] trades = [Trade("Jane Doe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "LAB")];
            Run("20261210", trades);
            StringAssert.StartsWith("20261210,", Read("lab.csv").Single());
            Publish();

            AddMapFileRows("lab", "19980102,lab", "20261208,lab", "20501231,trln");
            Run("20261211", trades);
            // Live read it on 12-10 from the old file; a backtest with these maps reads it that day from the new one
            StringAssert.StartsWith("20261210,", Read("trln.csv").Single());
            CollectionAssert.IsEmpty(UniverseFiles());
            Publish();
            // The old file keeps the row until the delivered ledger has its day
            Assert.AreEqual(1, Delivered("lab.csv").Length);
            Run("20261212", trades);
            CollectionAssert.IsEmpty(Read("lab.csv"));
            Publish();

            // A subscription to the company reads trln.csv from 12-09 on: it gets the trade once
            RunDaily("20261213", "20270120");
            Assert.AreEqual(1, Delivered("trln.csv").Length);
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains("Jane Doe")));
        }

        [Test]
        public void PartialPublicationRepairedAfterAMissedRunStaysOnceThroughTheReconciliation()
        {
            Run("20261209", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000"));
            Publish("universe");

            // 12-10 does not run; the repair dates the ticker row two days after the universe row
            RunDaily("20261211", "20270131");
            Assert.AreEqual(1, Delivered("aapl.csv").Count(x => x.Contains("Jane Doe")));
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains("Jane Doe")));
        }

        [Test]
        public void RunWithoutMapFilesWritesNothingAndTheMapsReturnBothOutputs()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");
            var mapFiles = Path.Combine(_root, "data", "equity", "usa", "map_files");
            Directory.Move(mapFiles, mapFiles + "-away");
            Run("20261209", Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000"));
            // Without the maps the ticker's file may be another company's
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
            Publish();

            Directory.Move(mapFiles + "-away", mapFiles);
            Run("20261210", Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
            CollectionAssert.AreEqual(new[] { "20261207", "20261210" }, Read("aapl.csv").Select(x => x[..8]));
            StringAssert.Contains(",AAPL,", Read(Path.Combine("universe", "20261210.csv")).Single(x => x.Contains("Jane Doe")));
        }

        [Test]
        public void FailedProcessingDateFailsTheRunAndPublishesTheRestOfTheWindow()
        {
            using var downloader = new FailingDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"),
                new DateTime(2026, 12, 8), Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000"));

            Assert.IsFalse(downloader.RunWindow(new DateTime(2026, 12, 8), 0, () => new DateTime(2026, 12, 9)));
            Assert.AreEqual(1, Read("aapl.csv").Length);
        }

        [Test]
        public void EmptyResponseForTheProcessingDateIsNoFailure()
        {
            using var downloader = new FailingDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"),
                DateTime.MinValue, Trade("Jane Doe", "2026-12-07", "2026-12-07T21:00:00.000", "2026-12-07T21:05:00.000"));

            Assert.IsTrue(downloader.RunWindow(new DateTime(2026, 12, 8), 0, () => new DateTime(2026, 12, 9)));
        }

        /// <summary>
        /// Answers each day of the window from memory: the trade on the day before the processing date, an empty
        /// response on the others, and a failed request on <paramref name="failing"/>
        /// </summary>
        private class FailingDownloader(string output, string processed, DateTime failing, string trade)
            : QuiverInsiderTradingDataDownloader(output, processed, "token")
        {
            public override bool Run(DateTime processDate)
            {
                if (processDate == failing)
                {
                    return false;
                }
                AddFetched(processDate == new DateTime(2026, 12, 7) ? $"[{trade}]" : "[]", processDate);
                return true;
            }
        }

        [Test]
        public void RenamedCompanysTradeGoesToTheFileItsSubscriptionReadsOnDelivery()
        {
            // SCVL is renamed SHOE on 06-12, after the upload and before the delivery
            AddMapFileRows("shoe", "19980102,scvl", "20260611,scvl", "20501231,shoe");
            string[] trades = [Trade("Jane Doe", "2026-06-10", "2026-06-11T15:00:00.000", "2026-06-11T15:05:00.000", "SCVL")];
            Run("20260612", trades);

            Assert.IsFalse(File.Exists(Path.Combine(_output, "scvl.csv")));
            StringAssert.StartsWith("SCVL R735QTJ8XC9X,SHOE,", Read(Path.Combine("universe", "20260612.csv")).Single());
            Publish();

            // A subscription to the company reads its ticker of the day
            var equity = new Symbol(SecurityIdentifier.GenerateEquity(new DateTime(1998, 1, 2), "SCVL", Market.USA), "SHOE");
            var config = new SubscriptionDataConfig(typeof(QuiverInsiderTrading), Symbol.CreateBase(typeof(QuiverInsiderTrading), equity, Market.USA),
                Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var source = new QuiverInsiderTrading().GetSource(config, new DateTime(2026, 6, 12), false).Source;
            var line = File.ReadAllLines(source).Single();
            Assert.AreEqual("Jane Doe", ((QuiverInsiderTrading)new QuiverInsiderTrading().Reader(config, line, DateTime.Today, false)).Name);

            // A refetch finds it delivered under the new ticker
            Run("20260613", trades);
            CollectionAssert.IsEmpty(Directory.GetFiles(_output, "s*.csv"));
            CollectionAssert.IsEmpty(UniverseFiles());

            // A refetch during a map outage writes nothing, and the maps' return adds nothing
            var mapFiles = Path.Combine(_root, "data", "equity", "usa", "map_files");
            Directory.Move(mapFiles, mapFiles + "-away");
            Run("20260614", trades);
            CollectionAssert.IsEmpty(Directory.GetFiles(_output, "s*.csv"));
            Publish();
            Directory.Move(mapFiles + "-away", mapFiles);
            Run("20260615", trades);
            CollectionAssert.IsEmpty(Directory.GetFiles(_output, "s*.csv"));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [Test]
        public void TickerAnotherCompanyUsedYearsAgoDoesNotMapToIt()
        {
            // CIPH's map file is missing: the company that used CIPH until 2008 was delisted as AWH in 2025
            AddMapFileRows("awh", "20000929,ciph", "20080303,ciph", "20200611,vrml", "20250416,awh");
            string[] trades = [Trade("Jane Doe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "CIPH")];
            Run("20261209", trades);

            StringAssert.StartsWith("20261209,", Read("ciph.csv").Single());
            Assert.IsFalse(File.Exists(Path.Combine(_output, "awh.csv")));
            CollectionAssert.IsEmpty(UniverseFiles());
            Publish();

            Run("20261210", trades);
            Assert.IsFalse(File.Exists(Path.Combine(_output, "ciph.csv")));
        }

        [Test]
        public void MapOutageKeepsAnOldTradeUntilTheMapsReturn()
        {
            Deliver("aapl.csv", DeliveredRow);
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{DeliveredRow[9..]}");
            var mapFiles = Path.Combine(_root, "data", "equity", "usa", "map_files");
            Directory.Move(mapFiles, mapFiles + "-away");
            Run("20261209", Trade("Jane Doe", "2026-08-28", "2026-08-31T21:00:00.000", "2026-08-31T21:05:00.000"),
                Trade("John Roe", "2026-12-02", "2026-12-02T21:00:00.000", "2026-12-02T21:05:00.000"));
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            Publish();

            // Neither is fetched again
            Directory.Move(mapFiles + "-away", mapFiles);
            Run("20261210", Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
            var universe = Read(Path.Combine("universe", "20261210.csv"));
            Assert.AreEqual(1, universe.Count(x => x.Contains("Jane Doe")));
            Assert.AreEqual(1, universe.Count(x => x.Contains("John Roe")));
            Assert.AreEqual(3, Read("aapl.csv").Length);
        }

        [Test]
        public void TickerThatMapsMonthsLaterReachesTheUniverseOnce()
        {
            Run("20260417", Trade("Jane Doe", "2026-04-15", "2026-04-16T21:00:00.000", "2026-04-16T21:05:00.000", "TSSI"));
            Publish();
            Run("20260718", Trade("Ann Poe", "2026-07-16", "2026-07-16T21:00:00.000", "2026-07-16T21:05:00.000", "MSFT"));
            Publish();

            // Its map arrives in December, listing it since 2024
            AddMapFile("tssi", "20241114");
            Run("20261210", Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
            StringAssert.Contains(",TSSI,", Read(Path.Combine("universe", "20261210.csv")).Single());
            Publish();

            Run("20261211", Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
            CollectionAssert.IsEmpty(UniverseFiles());
        }

        [TestCase("aapl.csv")]
        [TestCase("universe")]
        public void PartialPublicationIsCompletedOnceWithoutARefetch(string published)
        {
            Run("20261209", Trade("Jane Doe", "2026-12-01", "2026-12-01T21:00:00.000", "2026-12-01T21:05:00.000"));
            // Only one output is published: the ledger is lost
            Publish(published);

            foreach (var day in new[] { "20261210", "20261211", "20261212" })
            {
                Run(day, Trade("Ann Poe", "2026-12-08", "2026-12-08T21:00:00.000", "2026-12-08T21:05:00.000", "MSFT"));
                Publish();
            }

            var folder = Path.Combine(_root, "data", "alternative", "quiver", "insidertrading");
            Assert.AreEqual(1, File.ReadAllLines(Path.Combine(folder, "aapl.csv")).Count(x => x.Contains("Jane Doe")));
            Assert.AreEqual(1, Directory.GetFiles(Path.Combine(folder, "universe")).SelectMany(File.ReadAllLines).Count(x => x.Contains("Jane Doe")));
        }

        [Test]
        public void RunThatCrossesMidnightPublishesForTheDayAfterItEnds()
        {
            // Sunday 23:55 UTC: each request takes a minute, so the window is fetched on Monday
            using var downloader = new ClockDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"),
                new DateTime(2026, 12, 13, 23, 55, 0), Trade("Jane Doe", "2026-12-12", "2026-12-13T21:00:00.000", "2026-12-13T21:05:00.000"));

            Assert.IsTrue(downloader.RunWindow(new DateTime(2026, 12, 13), 0, () => downloader.Now.Date.AddDays(1)));

            // Live read Monday's file at its start
            StringAssert.StartsWith("20261215,", Read("aapl.csv").Single());
            CollectionAssert.AreEqual(new[] { "20261215.csv" }, UniverseFiles());
        }

        /// <summary>
        /// Answers the window's last day with a trade, a minute per request
        /// </summary>
        private class ClockDownloader(string output, string processed, DateTime now, string trade)
            : QuiverInsiderTradingDataDownloader(output, processed, "token")
        {
            public DateTime Now { get; private set; } = now;

            public override bool Run(DateTime processDate)
            {
                Now = Now.AddMinutes(1);
                AddFetched(processDate == new DateTime(2026, 12, 13) ? $"[{trade}]" : "[]", processDate);
                return true;
            }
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
            // Saturday's run, then Sunday's, which adds to Monday's file before live opens it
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
            CollectionAssert.AreEqual(new[] { "20261212", "20261213", "20261213", "20261214" }, File.ReadAllLines(Path.Combine(folder, "aapl.csv")).Select(x => x[..8]));
            CollectionAssert.AreEqual(new[] { "20261214.csv" }, Directory.GetFiles(Path.Combine(folder, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            CollectionAssert.AreEqual(new[] { "20261214 00:00: Ann Poe, Bob Lee, Jane Doe, John Roe" }, received);
        }

        [Test]
        public void FilingUploadedWeeksLateIsPublishedOnce()
        {
            var uploads = new Dictionary<DateTime, string[]>();
            uploads[new(2026, 11, 16)] = [Trade("Jane Doe", "2026-11-13", "2026-11-16T21:00:00.000", "2026-12-09T21:05:00.000")];
            foreach (var day in new[] { "20261211", "20261212", "20261213" })
            {
                RunWindow(day, uploads);
                Publish();
            }

            StringAssert.StartsWith("20261211,", Delivered("aapl.csv").Single());
            Assert.AreEqual(1, DeliveredUniverse().Length);
        }

        [Test]
        public void TradeWithoutAFilingTimeDoesNotStopLaterRuns()
        {
            Run("20261209", Trade("Jane Doe", "2026-12-04", "", "2026-12-07T21:05:00.000").Replace("\"fileDate\": \"\", ", ""));
            Publish();
            StringAssert.StartsWith("20261209,,20261204,", Delivered("aapl.csv").Single());

            Run("20261210", Trade("John Roe", "2026-12-07", "2026-12-08T17:00:00.000", "2026-12-08T21:05:00.000"));
            Publish();

            Assert.AreEqual(2, Delivered("aapl.csv").Length);
            Assert.AreEqual(2, DeliveredUniverse().Length);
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
        }

        private void Run(string availableDate, params string[] trades)
        {
            var date = DateTime.ParseExact(availableDate, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            using var downloader = new QuiverInsiderTradingDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            downloader.AddFetched($"[{string.Join(",", trades)}]", date.AddDays(-2));
            Assert.IsTrue(downloader.Flush(date));
        }

        /// <summary>
        /// Daily runs, each published, whose response has only an unrelated trade
        /// </summary>
        private void RunDaily(string first, string last)
        {
            var end = DateTime.ParseExact(last, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            for (var date = DateTime.ParseExact(first, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture); date <= end; date = date.AddDays(1))
            {
                Run($"{date:yyyyMMdd}", Trade("Ann Poe", $"{date.AddDays(-2):yyyy-MM-dd}", $"{date.AddDays(-2):yyyy-MM-dd}T21:00:00.000", $"{date.AddDays(-2):yyyy-MM-dd}T21:05:00.000", "UWHR"));
                Publish();
            }
        }

        private string[] Delivered(string name) => File.ReadAllLines(Path.Combine(_processed, name));

        private string[] DeliveredUniverse() => Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).ToArray();

        private void Deliver(string name, params string[] lines) => File.WriteAllLines(Path.Combine(_processed, name), lines);

        private void AddMapFile(string ticker, string listed, params string[] renames) =>
            AddMapFileRows(ticker, [$"{listed},{ticker}", .. renames.Length > 0 ? renames : [$"20501231,{ticker}"]]);

        private void AddMapFileRows(string name, params string[] rows)
        {
            using var zip = ZipFile.Open(Path.Combine(_root, "data", "equity", "usa", "map_files", "map_files_20261128.zip"), ZipArchiveMode.Update);
            zip.GetEntry($"{name}.csv")?.Delete();
            using var writer = new StreamWriter(zip.CreateEntry($"{name}.csv").Open());
            writer.Write(string.Concat(rows.Select(x => $"{x},Q\n")));
        }

        /// <summary>
        /// Moves the run's files where live algorithms and the next run read them; the others are lost
        /// </summary>
        /// <param name="only">The files, or folder, published, all by default</param>
        private void Publish(string only = null)
        {
            var live = Path.Combine(_root, "data", "alternative", "quiver", "insidertrading");
            foreach (var path in Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories))
            {
                var name = Path.GetRelativePath(_output, path);
                if (only != null && !name.StartsWith(only, StringComparison.Ordinal))
                {
                    File.Delete(path);
                    continue;
                }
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
