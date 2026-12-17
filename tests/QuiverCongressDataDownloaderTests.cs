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
    public class QuiverCongressDataDownloaderTests
    {
        private const string Sid = "AAPL R735QTJ8XC9X";

        private string _root;
        private string _processed;
        private string _output;
        private string _dataFolder;

        [SetUp]
        public void SetUp()
        {
            _root = Path.Combine(Path.GetTempPath(), "quiver-congress-tests-" + Guid.NewGuid().ToString("N"));
            _processed = Path.Combine(_root, "processed", "quiver", "congresstrading");
            _output = Path.Combine(_root, "output", "quiver", "congresstrading");

            var data = Path.Combine(_root, "data");
            var mapFiles = Path.Combine(data, "equity", "usa", "map_files");
            Directory.CreateDirectory(mapFiles);
            using (var zip = ZipFile.Open(Path.Combine(mapFiles, "map_files_20261128.zip"), ZipArchiveMode.Create))
            using (var writer = new StreamWriter(zip.CreateEntry("aapl.csv").Open()))
            {
                writer.Write("19980102,aapl,Q\n20501231,aapl,Q\n");
            }
            using (var zip = ZipFile.Open(Path.Combine(mapFiles, "map_files_20261128.zip"), ZipArchiveMode.Update))
            {
                // KAL maps until 2010, then names a security whose history starts before 1998
                using (var writer = new StreamWriter(zip.CreateEntry("kal.csv").Open()))
                {
                    writer.Write("19980102,kal,Q\n20100101,kal,Q\n");
                }
                using (var writer = new StreamWriter(zip.CreateEntry("xyz.csv").Open()))
                {
                    writer.Write("19950103,xyz,Q\n20150101,xyz,Q\n20501231,kal,Q\n");
                }
            }

            var marketHours = FindLeanMarketHours();
            if (marketHours == null)
            {
                Assert.Ignore("Needs Lean's Data/market-hours next to this repository");
            }
            Directory.CreateDirectory(Path.Combine(data, "market-hours"));
            File.Copy(marketHours, Path.Combine(data, "market-hours", "market-hours-database.json"));

            _dataFolder = Config.Get("data-folder");
            Config.Set("data-folder", data);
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

        [TestCase("2020-07-26", "2020-03-06", "20200309", "2020-02-27", "20200228", "20200301.csv")]
        [TestCase("2025-05-20", "2024-11-27", "20241129", "2024-11-08", "20241111", "20241201.csv")]
        public void FirstBuildDatesBulkUploadedTradesTheTradingDayAfterTheirFiling(string bulkUploadDay, string filed, string dated,
            string otherFiled, string otherDated, string otherUniverseFile)
        {
            // Both trades carry the upload date of one of Quiver's bulk loads, long after their filing
            Process("20261211",
                Trade(filed, bulkUploadDay, bulkUploadDay, "Jane Doe"),
                Trade(otherFiled, bulkUploadDay, bulkUploadDay, "John Roe"));

            CollectionAssert.AreEquivalent(new[]
            {
                Line(dated, dated, filed.Replace("-", ""), "Jane Doe"),
                Line(otherDated, otherDated, otherFiled.Replace("-", ""), "John Roe")
            }, Read(_output, "aapl.csv"));
            CollectionAssert.Contains(UniverseFiles(_output), otherUniverseFile);
        }

        [Test]
        public void FirstBuildDatesTradesTheTradingDayAfterTheirFiling()
        {
            Process("20261211",
                Trade("2026-11-06", "2026-11-06", "2026-11-06", "Jane Doe"),
                Trade("2026-11-25", "2026-11-25", "2026-11-25", "John Roe"));

            // A Friday filing is dated Monday; the day before Thanksgiving is dated the Friday after it
            CollectionAssert.AreEqual(new[]
            {
                Line("20261109", "20261109", "20261106", "Jane Doe"),
                Line("20261127", "20261127", "20261125", "John Roe")
            }, Read(_output, "aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261109.csv", "20261129.csv" }, UniverseFiles(_output));
        }

        [Test]
        public void FirstBuildDatesATradeUploadedLateByItsUpload()
        {
            Process("20261211",
                Trade("2026-11-06", "2026-11-06", "2026-11-06", "Jane Doe"),
                Trade("2026-11-25", "2026-12-08", "2026-12-08", "John Roe"));

            CollectionAssert.AreEqual(new[]
            {
                Line("20261109", "20261109", "20261106", "Jane Doe"),
                Line("20261208", "20261208", "20261125", "John Roe")
            }, Read(_output, "aapl.csv"));
        }

        [Test]
        public void TradeListedTwiceIsWrittenOnceAndALaterRunKeepsIt()
        {
            // Quiver lists one trade under two upload dates, and once more reformatted
            string[] trades =
            [
                Trade("2026-11-06", "2026-11-10", "2026-11-10", "Jane Doe"),
                Trade("2026-11-06", "2026-11-18", "2026-11-18", "Jane Doe"),
                Trade("2026-11-06", "2026-11-18", "2026-11-18", "Jane Doe").Replace("\"5.0\"", "\"5\"")
            ];
            Process("20261211", trades);
            CollectionAssert.AreEqual(new[] { Line("20261110", "20261110", "20261106", "Jane Doe") }, Read(_output, "aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261110.csv" }, UniverseFiles(_output));
            Directory.CreateDirectory(_processed);
            Publish();

            // A later run that adds a trade to the ticker keeps the delivered row, once
            Process("20261215", [.. trades, Trade("2026-12-10", "2026-12-14", "2026-12-14", "John Roe")]);

            CollectionAssert.AreEqual(new[]
            {
                Line("20261110", "20261110", "20261106", "Jane Doe"),
                Line("20261215", "20261214", "20261210", "John Roe")
            }, Read(_output, "aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261215.csv" }, UniverseFiles(_output));
        }

        [Test]
        public void DailyRunDatesNewTradesWithItselfAndKeepsTheDeliveredRows()
        {
            Deliver("aapl.csv", Line("20261206", "20261205", "20261202", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261206.csv"), $"{Sid},AAPL,{Row("20261205", "20261202", "Jane Doe")}");

            Process("20261208",
                // Delivered, then re-modified and re-uploaded by Quiver: it stays where it was
                Trade("2026-12-02", "2026-12-07", "2026-12-07", "Jane Doe"),
                // Uploaded after the last delivered day: live first gets it with this run
                Trade("2026-12-06", "2026-12-07", "2026-12-07", "John Roe"));

            CollectionAssert.AreEqual(new[]
            {
                Line("20261206", "20261205", "20261202", "Jane Doe"),
                Line("20261208", "20261207", "20261206", "John Roe")
            }, Read(_output, "aapl.csv"));
            CollectionAssert.AreEqual(new[] { "20261208.csv" }, UniverseFiles(_output));
            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,{Row("20261207", "20261206", "John Roe")}" },
                Read(_output, Path.Combine("universe", "20261208.csv")));
        }

        [Test]
        public void SecondRunOnADayWritesNothingAndTheNextDayAddsItsTrades()
        {
            Deliver("aapl.csv", Line("20261208", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261208.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            string[] trades = [Trade("2026-12-06", "2026-12-07", "2026-12-07", "Jane Doe"), Trade("2026-12-07", "2026-12-08", "2026-12-08", "John Roe")];

            // Live drops rows added to a file it read
            Process("20261208", trades);
            CollectionAssert.IsEmpty(UniverseFiles(_output));

            Process("20261209", trades);
            CollectionAssert.AreEqual(new[] { "20261209.csv" }, UniverseFiles(_output));
            CollectionAssert.AreEqual(new[]
            {
                Line("20261208", "20261207", "20261206", "Jane Doe"),
                Line("20261209", "20261208", "20261207", "John Roe")
            }, Read(_output, "aapl.csv"));
        }

        [Test]
        public void TradeUnmappedOnItsDateGetsItsTickerFileAndNoUniverse()
        {
            string[] trades =
            [
                Trade("2005-03-01", "2025-05-20", "2025-05-20", "Jane Doe", "KAL", "2005-02-28"),
                Trade("2020-03-02", "2025-05-20", "2025-05-20", "John Roe", "KAL", "2020-02-28")
            ];
            Process("20261211", trades);

            CollectionAssert.AreEqual(new[]
            {
                Line("20050302", "20050302", "20050301", "Jane Doe", "20050228"),
                Line("20200303", "20200303", "20200302", "John Roe", "20200228")
            }, Read(_output, "kal.csv"));
            CollectionAssert.AreEqual(new[] { "20050302.csv" }, UniverseFiles(_output));
            Directory.CreateDirectory(_processed);
            Publish();

            // A daily run with the same response finds both rows delivered and still cannot map the second
            Process("20261212", trades);
            Assert.IsFalse(File.Exists(Path.Combine(_output, "kal.csv")));
            CollectionAssert.IsEmpty(UniverseFiles(_output));
            CollectionAssert.IsEmpty(OutputFiles());
        }

        [Test]
        public void TradeIsMappedOnItsTradeDateAndDeliveredToItsCompanysTicker()
        {
            // CEIX is renamed CNR on 12-16; OLDCO traded as REUS until 12-08 and another company lists as REUS on 12-09
            AddMapFile("cnr", "19980102,ceix", "20261215,ceix", "20501231,cnr");
            AddMapFile("oldco", "19980102,oldco", "20261130,oldco", "20261208,reus");
            AddMapFile("reus", "20261209,reus", "20501231,reus");
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            string[] trades =
            [
                Trade("2026-12-14", "2026-12-15", "2026-12-15", "John Roe", "CEIX", "2026-12-10"),
                Trade("2026-12-14", "2026-12-15", "2026-12-15", "Ann Poe", "REUS", "2026-12-07"),
                Trade("2026-12-14", "2026-12-15", "2026-12-15", "Bob Lee", "REUS", "2026-12-10")
            ];

            Process("20261216", trades);

            var universe = Read(_output, Path.Combine("universe", "20261216.csv"));
            StringAssert.IsMatch("^CEIX [^,]+,CNR,", universe.Single(x => x.Contains("John Roe")));
            StringAssert.StartsWith("OLDCO ", universe.Single(x => x.Contains("Ann Poe")));
            StringAssert.StartsWith("REUS ", universe.Single(x => x.Contains("Bob Lee")));
            // A subscription reads its ticker of the day; OLDCO is delisted, and REUS is another company's by then
            StringAssert.Contains("John Roe", Read(_output, "cnr.csv").Single());
            StringAssert.Contains("Bob Lee", Read(_output, "reus.csv").Single());
            Assert.IsFalse(File.Exists(Path.Combine(_output, "ceix.csv")));
            Publish();

            Process("20261217", trades);
            CollectionAssert.IsEmpty(OutputFiles());
            Publish();

            // Past the fetch window and the reconciliation, and refetched then, the universe-only trade stays OLDCO's alone
            RunDaily("20261218", "20270125");
            Process("20270126", [.. trades.Select(x => x.Replace("2026-12-15", "2027-01-25"))]);
            Publish();
            CollectionAssert.AreEqual(new[] { "Bob Lee" }, Read(_processed, "reus.csv").Select(x => x.Split(',')[4]));
            CollectionAssert.AreEqual(new[] { "OLDCO " }, DeliveredUniverse().Where(x => x.Contains("Ann Poe")).Select(x => x[..6]));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void PartialPublicationIsCompletedOnce(bool tickerFilePublished)
        {
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            string[] trades = [Trade("2026-12-07", "2026-12-08", "2026-12-08", "John Roe")];
            Process("20261209", trades);

            // Only one output is published: the ledger is lost
            var published = tickerFilePublished ? "aapl.csv" : Path.Combine("universe", "20261209.csv");
            Deliver(published, Read(_output, published));
            Directory.Delete(_output, true);
            foreach (var day in new[] { "20261209", "20261210", "20261211" })
            {
                Process(day, trades);
                Publish();
            }

            Assert.AreEqual(1, Read(_processed, "aapl.csv").Count(x => x.Contains("John Roe")));
            Assert.AreEqual(1, Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).Count(x => x.Contains("John Roe")));
        }

        [Test]
        public void RunWithoutMapFilesWritesNothingAndTheMapsReturnBothOutputs()
        {
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            string[] trades = [Trade("2026-12-07", "2026-12-08", "2026-12-08", "John Roe")];
            var mapFiles = Path.Combine(_root, "data", "equity", "usa", "map_files");
            Directory.Move(mapFiles, mapFiles + "-away");
            Process("20261209", trades);
            // Without the maps the ticker's file may be another company's
            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles(_output));
            Publish();

            Directory.Move(mapFiles + "-away", mapFiles);
            Process("20261210", trades);
            StringAssert.StartsWith("20261210,", Read(_output, "aapl.csv").Single(x => x.Contains("John Roe")));
            StringAssert.Contains("John Roe", Read(_output, Path.Combine("universe", "20261210.csv")).Single());
        }

        [Test]
        public void RefetchDuringAMapOutageAfterARenameWritesNothing()
        {
            AddMapFile("cnr", "19980102,ceix", "20261215,ceix", "20501231,cnr");
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            string[] trades = [Trade("2026-12-14", "2026-12-15", "2026-12-15", "John Roe", "CEIX", "2026-12-10")];
            Process("20261216", trades);
            StringAssert.Contains("John Roe", Read(_output, "cnr.csv").Single());
            Publish();

            var mapFiles = Path.Combine(_root, "data", "equity", "usa", "map_files");
            Directory.Move(mapFiles, mapFiles + "-away");
            Process("20261217", trades);
            Publish();
            Directory.Move(mapFiles + "-away", mapFiles);
            Process("20261218", trades);

            Assert.IsFalse(File.Exists(Path.Combine(_processed, "ceix.csv")));
            Assert.IsFalse(File.Exists(Path.Combine(_output, "cnr.csv")));
            CollectionAssert.IsEmpty(UniverseFiles(_output));
        }

        [Test]
        public void PartialPublicationRepairedAfterAMissedRunStaysOnceThroughTheReconciliation()
        {
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            Process("20261209", Trade("2026-12-07", "2026-12-08", "2026-12-08", "John Roe"));
            var published = Path.Combine("universe", "20261209.csv");
            Deliver(published, Read(_output, published));
            Directory.Delete(_output, true);

            // 12-10 does not run; the repair dates the ticker row two days after the universe row
            RunDaily("20261211", "20270131");
            Assert.AreEqual(1, Read(_processed, "aapl.csv").Count(x => x.Contains("John Roe")));
            Assert.AreEqual(1, DeliveredUniverse().Count(x => x.Contains("John Roe")));
        }

        [Test]
        public void TradeRelabeledWithItsCompanysLaterTickerMapsToThatCompany()
        {
            // Frank's traded as FI until 2021-10-01, then as XPRO; Fiserv took FI in 2023
            AddMapFile("xpro", "20130809,fi", "20211001,fi", "20501231,xpro");
            AddMapFile("fisv", "19980102,fisv", "20230606,fisv", "20501231,fi");
            Process("20250601",
                Trade("2021-10-08", "2025-05-20", "2025-05-20", "Jane Doe", "FI", "2021-10-07"),
                Trade("2021-10-08", "2021-10-09", "2021-10-09", "John Roe", "FI", "2021-10-07"));

            var universe = Directory.GetFiles(Path.Combine(_output, "universe")).SelectMany(File.ReadAllLines).ToList();
            // Quiver's 2025 label means Fiserv; its 2021 one, the company that had just left FI
            StringAssert.StartsWith("FISV R735QTJ8XC9X,", universe.Single(x => x.Contains("Jane Doe")));
            StringAssert.StartsWith("FI ", universe.Single(x => x.Contains("John Roe")));
        }

        [TestCase("2020-07-26", "2025-05-20")]
        [TestCase("2025-05-20", "2020-07-26")]
        public void TradeLabeledTwiceGoesToTheCompanyOfItsFirstLabel(string first, string second)
        {
            AddMapFile("prdo", "19980129,ceco", "20200102,ceco", "20501231,prdo");
            AddMapFile("ceco", "19980102,cece", "20220105,cece", "20501231,ceco");
            Process("20261214", Trade("2020-01-06", first, first, "Jane Doe", "CECO", "2020-01-03"),
                Trade("2020-01-06", second, second, "Jane Doe", "CECO", "2020-01-03"));

            StringAssert.StartsWith("CECO ", Directory.GetFiles(Path.Combine(_output, "universe")).SelectMany(File.ReadAllLines).Single());
            Assert.AreEqual(1, Read(_output, "prdo.csv").Length);
            CollectionAssert.DoesNotContain(OutputFiles(), "cece.csv");
        }

        [TestCase("PRDO", "CECO")]
        [TestCase("CECO", "PRDO")]
        public void TradeUnderTwoTickersKeepsItsCompanyWhenOneIsLabeledAgain(string first, string second)
        {
            AddMapFile("prdo", "19980129,ceco", "20200102,ceco", "20501231,prdo");
            AddMapFile("ceco", "19980102,cece", "20220105,cece", "20501231,ceco");
            Directory.CreateDirectory(_processed);
            Process("20250516", Trade("2020-01-06", "2020-07-26", "2020-07-26", "Jane Doe", first, "2020-01-03"),
                Trade("2020-01-06", "2020-07-26", "2020-07-26", "Jane Doe", second, "2020-01-03"));
            Publish();
            Process("20250521", Trade("2020-01-06", "2025-05-20", "2025-05-20", "Jane Doe", "CECO", "2020-01-03"));
            Publish();

            StringAssert.StartsWith("CECO ", Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).Single());
            Assert.AreEqual(1, Read(_processed, "prdo.csv").Length);
            Assert.IsFalse(File.Exists(Path.Combine(_processed, "cece.csv")));
        }

        [Test]
        public void TradeListedUnderTwoTickersOfItsCompanyIsWrittenOnce()
        {
            AddMapFile("lhx", "19980102,hrs", "20190630,hrs", "20501231,lhx");
            Process("20261214", Trade("2018-06-08", "2025-05-20", "2025-05-20", "Ro Khanna", "HRS", "2018-05-08"),
                Trade("2018-06-08", "2025-05-20", "2025-05-20", "Ro Khanna", "LHX", "2018-05-08"));

            Assert.AreEqual(1, Read(_output, "hrs.csv").Length);
            CollectionAssert.DoesNotContain(OutputFiles(), "lhx.csv");
            Assert.AreEqual(1, Directory.GetFiles(Path.Combine(_output, "universe")).SelectMany(File.ReadAllLines).Count());
        }

        [Test]
        public void ReuploadOfAnOldUniverseOnlyTradeAddsNothing()
        {
            // The old ASX was delisted in April 2018 and another company took ASX the next day
            AddMapFile("asx", "19980102,asx", "20180429,asx");
            AddMapFile("ase", "19980102,ase", "20180429,ase", "20501231,asx");
            Process("20180825", Trade("2018-08-20", "2018-08-20", "2018-08-20", "Jane Doe", "ASX", "2017-08-14"));
            StringAssert.StartsWith("ASX R735QTJ8XC9X,ASX,", Read(_output, Path.Combine("universe", "20180821.csv")).Single());
            CollectionAssert.AreEqual(new[] { "20180821.csv" }, OutputFiles());
            Directory.CreateDirectory(_processed);
            Publish();

            Process("20261216", Trade("2018-08-20", "2026-12-15", "2026-12-15", "Jane Doe", "ASX", "2017-08-14"));
            CollectionAssert.IsEmpty(OutputFiles());
        }

        [Test]
        public void FirstBuildSkipsTheDayAnotherCompanyHandsItsTickerOver()
        {
            AddMapFile("bn", "19980102,bam", "20221209,bam", "20501231,bn");
            AddMapFile("bam", "20221201,bamw", "20221209,bamw", "20501231,bam");
            // Available on December 10
            Process("20261214", Trade("2022-12-08", "2022-12-10", "2022-12-10", "Jane Doe", "BAMW", "2022-12-02"));

            StringAssert.StartsWith("20221211,", Read(_output, "bam.csv").Single());
            Assert.AreEqual(1, Read(_output, Path.Combine("universe", "20221211.csv")).Length);
        }

        private void AddMapFile(string ticker, params string[] rows)
        {
            using var zip = ZipFile.Open(Path.Combine(_root, "data", "equity", "usa", "map_files", "map_files_20261128.zip"), ZipArchiveMode.Update);
            using var writer = new StreamWriter(zip.CreateEntry($"{ticker}.csv").Open());
            writer.Write(string.Concat(rows.Select(x => $"{x},Q\n")));
        }

        [Test]
        public void DailyRunAddsATradeUploadedAfterTheLastRunOnItsDay()
        {
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");

            // Uploaded on the last delivered day, after that day's run
            Process("20261208", Trade("2026-12-06", "2026-12-07", "2026-12-07", "John Roe"));

            CollectionAssert.AreEqual(new[] { $"{Sid},AAPL,{Row("20261207", "20261206", "John Roe")}" },
                Read(_output, Path.Combine("universe", "20261208.csv")));
        }

        [Test]
        public void LiveGetsWhatABacktestGets()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 7, 13, 0, 0));
            Deliver("aapl.csv", Line("20261207", "20261207", "20261206", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261207.csv"), $"{Sid},AAPL,{Row("20261207", "20261206", "Jane Doe")}");
            Publish();
            var live = CreateLiveEnumerator(new DateTime(2026, 12, 7, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // The day's run, then a second run the same day with a trade uploaded after the first
            Process("20261208", Trade("2026-12-07", "2026-12-08", "2026-12-08", "John Roe"));
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 13, 0, 0));
            received.AddRange(ReadLive(live));
            string[] trades = [Trade("2026-12-07", "2026-12-08", "2026-12-08", "John Roe"), Trade("2026-12-08", "2026-12-08", "2026-12-08", "Ann Poe")];
            Process("20261208", trades);
            Publish();
            timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, 8, 23, 0, 0));
            received.AddRange(ReadLive(live));
            // The next day's run adds what the second one found
            Process("20261209", trades);
            Publish();
            foreach (var time in new[] { new DateTime(2026, 12, 9, 13, 0, 0), new DateTime(2026, 12, 10, 1, 0, 0) })
            {
                timeProvider.SetCurrentTimeUtc(time);
                received.AddRange(ReadLive(live));
            }

            CollectionAssert.AreEqual(new[] { "20261208 00:00: Jane Doe", "20261209 00:00: John Roe", "20261210 00:00: Ann Poe" }, received);
            // A backtest reads every file as published
            CollectionAssert.AreEqual(new[] { "20261207.csv", "20261208.csv", "20261209.csv" },
                Directory.GetFiles(Path.Combine(_root, "data", "alternative", "quiver", "congresstrading", "universe")).Select(Path.GetFileName).OrderBy(x => x));
        }

        [Test]
        public void WeekendTradesGoToTheFileSelectedAtMondaysStart()
        {
            var timeProvider = new ManualTimeProvider(new DateTime(2026, 12, 10, 13, 0, 0));
            Deliver("aapl.csv", Line("20261210", "20261210", "20261209", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261210.csv"), $"{Sid},AAPL,{Row("20261210", "20261209", "Jane Doe")}");
            Publish();
            var live = CreateLiveEnumerator(new DateTime(2026, 12, 10, 12, 0, 0), timeProvider);
            var received = ReadLive(live);

            // Friday's run, a second run on Friday, Saturday's, Sunday's and Monday's, each finding a new trade
            string[] trades = [Trade("2026-12-10", "2026-12-11", "2026-12-11", "John Roe")];
            Process("20261211", trades);
            Publish();
            trades = [.. trades, Trade("2026-12-11", "2026-12-11", "2026-12-11", "Ann Poe")];
            Process("20261211", trades);
            Publish();
            Process("20261212", trades);
            Publish();
            trades = [.. trades, Trade("2026-12-11", "2026-12-13", "2026-12-13", "Bob Lee")];
            Process("20261213", trades);
            Publish();
            Process("20261214", trades);
            Publish();
            foreach (var day in new[] { 11, 12, 13, 14, 15 })
            {
                timeProvider.SetCurrentTimeUtc(new DateTime(2026, 12, day, 13, 0, 0));
                received.AddRange(ReadLive(live));
            }

            // Sunday's run finds Sunday's file delivered, which live is reading, so Monday's run adds its trade
            CollectionAssert.AreEqual(new[] { "20261210", "20261211", "20261212", "20261214" }, Read(_processed, "aapl.csv").Select(x => x[..8]));
            CollectionAssert.AreEqual(new[] { "20261210.csv", "20261213.csv", "20261214.csv" },
                Directory.GetFiles(Path.Combine(_processed, "universe")).Select(Path.GetFileName).OrderBy(x => x));
            CollectionAssert.AreEqual(new[] { "20261211 00:00: Jane Doe", "20261214 00:00: John Roe, Ann Poe", "20261215 00:00: Bob Lee" }, received);
        }

        [Test]
        public void DailyRunSkipsADeliveredTradeQuiverReformatted()
        {
            Deliver("aapl.csv", Line("20261206", "20261205", "20261202", "Jane Doe").Replace(",5.0,", ",5,"));
            Deliver(Path.Combine("universe", "20261206.csv"), $"{Sid},AAPL,{Row("20261205", "20261202", "Jane Doe").Replace(",5.0,", ",5,")}");

            Process("20261208", Trade("2026-12-02", "2026-12-07", "2026-12-07", "Jane Doe"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
        }

        [Test]
        public void DailyRunWritesNothingWhenEveryTradeIsDelivered()
        {
            Deliver("aapl.csv", Line("20261206", "20261205", "20261202", "Jane Doe"));
            Deliver(Path.Combine("universe", "20261206.csv"), $"{Sid},AAPL,{Row("20261205", "20261202", "Jane Doe")}");

            Process("20261208", Trade("2026-12-02", "2026-12-07", "2026-12-07", "Jane Doe"));

            Assert.IsFalse(File.Exists(Path.Combine(_output, "aapl.csv")));
            CollectionAssert.IsEmpty(UniverseFiles(_output));
        }

        private void Process(string today, params string[] trades)
        {
            using var downloader = new QuiverCongressDataDownloader(Path.Combine(_root, "output"), Path.Combine(_root, "processed"), "token");
            Assert.IsTrue(downloader.Process($"[{string.Join(",", trades)}]",
                DateTime.ParseExact(today, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture)));
        }

        /// <summary>
        /// Moves the run's files where live algorithms and the next run read them
        /// </summary>
        private void Publish()
        {
            var live = Path.Combine(_root, "data", "alternative", "quiver", "congresstrading");
            foreach (var path in Directory.GetFiles(_processed, "*.csv", SearchOption.AllDirectories)
                .Concat(Directory.Exists(_output) ? Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories) : []))
            {
                var name = Path.GetRelativePath(path.StartsWith(_output) ? _output : _processed, path);
                foreach (var target in new[] { Path.Combine(_processed, name), Path.Combine(live, name) })
                {
                    Directory.CreateDirectory(Path.GetDirectoryName(target));
                    if (path != target)
                    {
                        File.Copy(path, target, true);
                    }
                }
                if (path.StartsWith(_output))
                {
                    File.Delete(path);
                }
            }
        }

        private static IEnumerator<BaseData> CreateLiveEnumerator(DateTime algorithmStart, ITimeProvider timeProvider)
        {
            var symbol = Symbol.Create("QuiverQuantCongressUniverse", SecurityType.Base, Market.USA);
            var config = new SubscriptionDataConfig(typeof(QuiverQuantCongressUniverse), symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(true, null, security, config, algorithmStart, algorithmStart.AddDays(5));
            return new LiveCustomDataSubscriptionEnumeratorFactory(timeProvider, null).CreateEnumerator(request, new DefaultDataProvider());
        }

        /// <summary>
        /// The selections live gets now, each as its end time and the members of its rows
        /// </summary>
        private static List<string> ReadLive(IEnumerator<BaseData> live)
        {
            List<string> received = [];
            while (live.MoveNext() && live.Current != null)
            {
                var selection = (BaseDataCollection)live.Current;
                received.Add(string.Join(", ", selection.Data.Cast<QuiverQuantCongressUniverse>().Select(x => x.Representative))
                    .Insert(0, $"{selection.EndTime:yyyyMMdd HH:mm}: "));
            }
            return received;
        }

        private void Deliver(string name, params string[] lines)
        {
            var path = Path.Combine(_processed, name);
            Directory.CreateDirectory(Path.GetDirectoryName(path));
            File.WriteAllLines(path, lines);
        }

        /// <summary>
        /// Daily runs, each published, whose response has only an unrelated trade
        /// </summary>
        private void RunDaily(string first, string last)
        {
            var end = DateTime.ParseExact(last, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            for (var date = DateTime.ParseExact(first, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture); date <= end; date = date.AddDays(1))
            {
                Process($"{date:yyyyMMdd}", Trade($"{date.AddDays(-2):yyyy-MM-dd}", $"{date.AddDays(-1):yyyy-MM-dd}", $"{date.AddDays(-1):yyyy-MM-dd}", "Zed Doe", "UWHR", $"{date.AddDays(-3):yyyy-MM-dd}"));
                Publish();
            }
        }

        /// <summary>
        /// The run's ticker and universe files
        /// </summary>
        private string[] OutputFiles() =>
            [.. Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories).Select(Path.GetFileName).Where(x => !x.StartsWith('_'))];

        private string[] DeliveredUniverse() => Directory.GetFiles(Path.Combine(_processed, "universe")).SelectMany(File.ReadAllLines).ToArray();

        private static string[] Read(string folder, string name) => File.ReadAllLines(Path.Combine(folder, name));

        private static string[] UniverseFiles(string folder)
        {
            var universe = Path.Combine(folder, "universe");
            return Directory.Exists(universe)
                ? Directory.GetFiles(universe).Select(Path.GetFileName).OrderBy(x => x).ToArray()
                : [];
        }

        private static string Trade(string filed, string uploaded, string modified, string name, string ticker = "AAPL", string traded = "2026-10-30") => $$"""
            {"Ticker": "{{ticker}}", "TickerType": "ST", "Traded": "{{traded}}", "Transaction": "Purchase",
             "Trade_Size_USD": "$1,001 - $15,000", "Name": "{{name}}", "Filed": "{{filed}}", "Party": "Democratic",
             "District": "5.0", "Chamber": "House", "Quiver_Upload_Time": "{{uploaded}}", "State": "Texas",
             "last_modified": "{{modified}}"}
            """;

        private static string Row(string recorded, string filed, string name, string traded = "20261030") =>
            $"{recorded},{filed},{traded},{name},Buy,1001,15000,Representatives,Democratic,5.0,Texas";

        private static string Line(string date, string recorded, string filed, string name, string traded = "20261030") =>
            $"{date},{Row(recorded, filed, name, traded)}";

        // CI checks Lean out next to this repository
        private static string FindLeanMarketHours()
        {
            for (var folder = new DirectoryInfo(AppContext.BaseDirectory); folder != null; folder = folder.Parent)
            {
                var path = Path.Combine(folder.FullName, "Lean", "Data", "market-hours", "market-hours-database.json");
                if (File.Exists(path))
                {
                    return path;
                }
            }
            return null;
        }
    }
}
