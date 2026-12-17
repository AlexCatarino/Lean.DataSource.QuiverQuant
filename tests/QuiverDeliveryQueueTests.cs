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
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Linq;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Data.Auxiliary;
using QuantConnect.Data.UniverseSelection;
using QuantConnect.DataProcessing;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Lean.Engine.DataFeeds.Enumerators.Factories;
using QuantConnect.Securities;

namespace QuantConnect.DataLibrary.Tests
{
    /// <summary>
    /// Daily runs of the queue the datasets share, each published, with map files that change between runs
    /// </summary>
    [TestFixture]
    public class QuiverDeliveryQueueTests
    {
        private string _root;
        private string _processed;
        private string _output;
        private string _maps;
        private string _dataFolder;

        [SetUp]
        public void SetUp()
        {
            _root = Path.Combine(Path.GetTempPath(), "quiver-queue-tests-" + Guid.NewGuid().ToString("N"));
            _processed = Directory.CreateDirectory(Path.Combine(_root, "processed")).FullName;
            _output = Path.Combine(_root, "output");
            _maps = Path.Combine(_root, "data", "equity", "usa", "map_files", "map_files_20261128.zip");
            _dataFolder = Config.Get("data-folder");
            Config.Set("data-folder", Path.Combine(_root, "data"));
            Config.Set("map-file-provider-lookup-date", "20261128");
            Globals.Reset();
            SetMaps();
        }

        [TearDown]
        public void TearDown()
        {
            Config.Set("data-folder", _dataFolder);
            Config.Set("map-file-provider-lookup-date", string.Empty);
            Globals.Reset();
            // Lean's reader leaves the files before a rename to the finalizer
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Directory.Delete(_root, true);
        }

        [TestCase("20260611")]
        [TestCase("20251118")]
        public void RenameTheMapsLearnMonthsLaterReachesTheRenamedSubscriptionOnItsDay(string renamed)
        {
            SetMaps("scvl: 19980102,scvl 20501231,scvl");
            Run("20260612", ("SCVL", "buy,20260611"));
            RunDaily("20260613", "20260801");

            SetMaps($"shoe: 19980102,scvl {renamed},scvl 20501231,shoe");
            RunDaily("20260802", "20260915");

            CollectionAssert.AreEqual(new[] { "20260613" }, Subscription("SHOE", "buy,20260611"));
            CollectionAssert.AreEqual(new[] { "20260613" }, Universe("SCVL", "buy,20260611"));
        }

        [TestCase("20260613")]
        [TestCase("20261126")]
        public void PartOfALateRenamePublishedIsCompletedOnItsDay(string delivered)
        {
            var run = $"{Date(delivered).AddDays(-1):yyyyMMdd}";
            foreach (var lost in new[] { "none", "shoe", "scvl", "_", "shoe _", "scvl _", "rebuilt" })
            {
                TearDown();
                SetUp();
                SetMaps("scvl: 19980102,scvl 20501231,scvl");
                Run(run, ("SCVL", "buy,20260611"));
                RunDaily("20261126", "20261130");

                SetMaps("shoe: 19980102,scvl 20260611,scvl 20501231,shoe");
                Run("20261201", file => !lost.Split(' ').Any(file.StartsWith), ("UWHR", "other,20261201"));
                if (lost == "rebuilt")
                {
                    DeleteLedger();
                }
                RunDaily("20261202", "20270115");

                CollectionAssert.AreEqual(new[] { delivered }, Subscription("SHOE", "buy,20260611"), lost);
                CollectionAssert.AreEqual(new[] { delivered }, Universe(null, "buy,20260611"), lost);
                CollectionAssert.IsEmpty(Days("scvl.csv", "buy,20260611"), lost);
                Assert.AreEqual(1, Ledger("buy,20260611").Length, lost);
            }
        }

        [Test]
        public void RenameTheRunAfterADeliveryKeepsItsDay([Range(0, 3)] int lossyRun, [Values("none", "trln", "lab", "_", "trln _", "lab _", "universe", "universe _")] string lost)
        {
            var day = Date("20261208");
            for (var i = 0; i < 12; i++)
            {
                // The second run is the first whose maps know the rename
                SetMaps(i == 0 ? "fldm: 20110210,fldm 20230401,lab 20501231,lab" : "trln: 20110210,fldm 20230401,lab 20261208,lab 20501231,trln");
                var run = i;
                (string, string)[] rows = i < 3 ? [("LAB", "buy,20261208"), ("UWHR", $"other{i},20261208")] : [("UWHR", $"other{i},20261208")];
                Run($"{day.AddDays(i):yyyyMMdd}", file => run != lossyRun || !lost.Split(' ').Any(file.StartsWith), rows);
                foreach (var file in new[] { "lab.csv", "trln.csv" })
                {
                    CollectionAssert.IsSubsetOf(Days(file, "buy,20261208"), new[] { lossyRun == 0 && lost.StartsWith("lab") ? "20261210" : "20261209" }, $"{i} {file}");
                }
            }

            Assert.AreEqual(1, Subscription("TRLN", "buy,20261208").Length);
            Assert.AreEqual(1, Universe(null, "buy,20261208").Length);
            Assert.AreEqual(1, Ledger("buy,20261208").Length);
        }

        [TestCase("universe _")]
        [TestCase("_")]
        [TestCase("none")]
        public void MapOutageWhenARowIsSentUnderItsCompanysOtherTickerAddsNothing(string lost)
        {
            var maps = "cnr: 20171129,ceix 20250114,ceix 20501231,cnr";
            SetMaps(maps);
            Run("20250121", file => !lost.Split(' ').Any(file.StartsWith), ("CEIX", "buy,20250120"));
            File.WriteAllBytes(_maps, []);
            Run("20250122", ("CEIX", "buy,20250120"), ("CNR", "buy,20250120"));
            SetMaps(maps);
            RunDaily("20250123", "20250220");

            CollectionAssert.AreEqual(new[] { "20250122" }, Subscription("CNR", "buy,20250120"));
            Assert.AreEqual(1, Universe(null, "buy,20250120").Length);
            Assert.AreEqual(1, Ledger("buy,20250120").Length);
        }

        [TestCase("ACHV", "QUIT", "none")]
        [TestCase("ACHV", "QUIT", "_")]
        [TestCase("ACHV", "QUIT", "_ achv")]
        [TestCase("QUIT", "ACHV", "none")]
        [TestCase("QUIT", "ACHV", "_")]
        [TestCase("ACHV QUIT", "ACHV QUIT", "none")]
        [TestCase("QUIT ACHV", "QUIT ACHV", "none")]
        [TestCase("ACHV QUIT", "QUIT", "_")]
        // The company took the ticker more than 30 days after the row's date
        [TestCase("ACHV", "QUIT", "none", "20261008")]
        [TestCase("ACHV", "QUIT", "_", "20261008")]
        [TestCase("ACHV", "QUIT", "_ achv", "20261008")]
        [TestCase("QUIT", "ACHV", "none", "20261008")]
        [TestCase("QUIT", "ACHV", "_", "20261008")]
        [TestCase("ACHV QUIT", "ACHV QUIT", "none", "20261008")]
        [TestCase("QUIT ACHV", "QUIT ACHV", "none", "20261008")]
        [TestCase("ACHV QUIT", "QUIT", "_", "20261008")]
        public void RowRelabeledBeforeTheMapsLearnTheRenameIsJoinedWhenTheyDo(string first, string second, string lost, string date = "20261124")
        {
            (string, string)[] Rows(string tickers) => [.. tickers.Split(' ').Select(x => (x, $"buy,{date}"))];
            SetMaps("achv: 19980102,achv 20501231,achv");
            Run("20261125", Rows(first));
            Run("20261127", file => !lost.Split(' ').Any(file.StartsWith), Rows(second));
            SetMaps("quit: 19980102,achv 20261109,achv 20501231,quit");
            Run("20261130", Rows("QUIT"));

            CollectionAssert.AreEqual(new[] { "20261126" }, Subscription("QUIT", $"buy,{date}"));

            // Past the days a run compares the files with the ledger
            RunDaily("20261201", "20270115");

            CollectionAssert.AreEqual(new[] { "20261126" }, Subscription("QUIT", $"buy,{date}"));
            // QUIT names no company yet
            CollectionAssert.AreEqual(new[] { first == "QUIT" ? "20261128" : "20261126" }, Universe(null, $"buy,{date}"));
            Assert.AreEqual(1, Ledger($"buy,{date}").Length);
        }

        [Test]
        public void DeliveredRowStaysWithACompanyThatTookItsTickerLongAfterItsDate()
        {
            SetMaps("achv: 19980102,achv 20501231,achv");
            Run("20261125", ("QUIT", "buy,20261008"));
            SetMaps("quit: 19980102,achv 20261109,achv 20501231,quit");
            RunDaily("20261126", "20261130");
            CollectionAssert.AreEqual(new[] { "20261126" }, Subscription("QUIT", "buy,20261008"));

            Run("20261201", ("ACHV", "buy,20261008"));
            RunDaily("20261202", "20270115");

            CollectionAssert.AreEqual(new[] { "20261126" }, Subscription("QUIT", "buy,20261008"));
            CollectionAssert.AreEqual(new[] { "20261202" }, Universe(null, "buy,20261008"));
        }

        [Test]
        public void RenameTheRunAfterBothTickersWereSentLeavesOneRow()
        {
            SetMaps("achv: 19980102,achv 20501231,achv");
            Run("20261125", ("ACHV", "buy,20261124"), ("QUIT", "buy,20261124"));
            SetMaps("quit: 19980102,achv 20261110,achv 20501231,quit");
            for (var day = Date("20261126"); day < Date("20261201"); day = day.AddDays(1))
            {
                Run($"{day:yyyyMMdd}", ("QUIT", "buy,20261124"));

                CollectionAssert.AreEqual(new[] { "20261126" }, Subscription("QUIT", "buy,20261124"), $"{day}");
            }
            CollectionAssert.IsEmpty(Days("achv.csv", "buy,20261124"));
        }

        [Test]
        public void RowSentUnderATickerItsCompanyTookLaterIsJoined()
        {
            // QUIT names no company on the row's date
            SetMaps("achv: 19980102,achv 20501231,achv");
            Run("20261125", ("ACHV", "buy,20261124"));
            Run("20261126", ("ACHV", "buy,20261124"), ("QUIT", "buy,20261124"));
            SetMaps("quit: 19980102,achv 20261126,achv 20501231,quit");
            Run("20261127", ("QUIT", "buy,20261124"));
            RunDaily("20261128", "20270115");

            CollectionAssert.AreEqual(new[] { "20261126" }, Subscription("QUIT", "buy,20261124"));
            CollectionAssert.AreEqual(new[] { "20261126" }, Universe(null, "buy,20261124"));
            Assert.AreEqual(1, Ledger("buy,20261124").Length);
        }

        [Test]
        public void RowDeliveredDuringAnOutageKeepsItsDayWhenItsMoveIsLost()
        {
            SetMaps("fldm: 20110210,fldm 20230401,lab 20501231,lab");
            Run("20261209", file => !file.StartsWith('_'), ("LAB", "buy,20261208"));
            File.WriteAllBytes(_maps, []);
            Run("20261210", ("LAB", "buy,20261208"));
            SetMaps("trln: 20110210,fldm 20230401,lab 20261208,lab 20501231,trln");
            Run("20261211", file => !file.StartsWith('_') && !file.StartsWith("trln"), ("LAB", "buy,20261208"));
            Run("20261212", ("LAB", "buy,20261208"));
            RunDaily("20261213", "20261220");

            CollectionAssert.AreEqual(new[] { "20261210" }, Subscription("TRLN", "buy,20261208"));
            CollectionAssert.AreEqual(new[] { "20261210" }, Universe(null, "buy,20261208"));
        }

        [TestCase("CECO", "CECE", "_")]
        [TestCase("CECE", "CECO", "_")]
        [TestCase("CECO", "CECE", "_ ceco")]
        [TestCase("CECE", "CECO", "_ ceco")]
        public void RecoveredRowIsNotTakenByACompanyThatUsedItsFilesTicker(string first, string second, string lost)
        {
            SetMaps("prdo: 19980129,ceco 20200103,ceco 20501231,prdo", "ceco: 19980102,cece 20220105,cece 20501231,ceco");
            Run("20261215", file => !lost.Split(' ').Any(file.StartsWith), ("CECE", "buy,20191227"));
            Run("20261216", (first, "buy,20191227"), (second, "buy,20191227"));
            Run("20261217", (first, "buy,20191227"), (second, "buy,20191227"));
            RunDaily("20261218", "20261225");

            CollectionAssert.AreEqual(new[] { lost == "_" ? "20261216" : "20261217" }, Subscription("CECO", "buy,20191227"));
            CollectionAssert.AreEqual(new[] { "20261217" }, Subscription("PRDO", "buy,20191227"));
            CollectionAssert.AreEqual(new[] { "20261216" }, Universe("CECE", "buy,20191227"));
            CollectionAssert.AreEqual(new[] { "20261217" }, Universe("CECO", "buy,20191227"));
        }

        [TestCase("CECO", "CECE")]
        [TestCase("CECE", "CECO")]
        public void SameContentOfTwoCompaniesSwappingFilesKeepsOneCopyEach(string first, string second)
        {
            File.Delete(_maps);
            Run("20261215", (first, "buy,20191227"), (second, "buy,20191227"));
            Run("20261216", (first, "buy,20191227"), (second, "buy,20191227"));
            SetMaps("prdo: 19980129,ceco 20200103,ceco 20501231,prdo", "ceco: 19980102,cece 20220105,cece 20501231,ceco");
            Run("20261217", (first, "buy,20191227"), (second, "buy,20191227"));

            CollectionAssert.AreEqual(new[] { "20261216" }, Subscription("CECO", "buy,20191227"));
            CollectionAssert.AreEqual(new[] { "20261216" }, Subscription("PRDO", "buy,20191227"));
        }

        [Test]
        public void StoreWithoutMapFilesThatGotARowUnderTwoTickersSelectsItOnce()
        {
            File.Delete(_maps);
            Run("20250121", ("CEIX", "buy,20250120"));
            Run("20250122", ("CNR", "buy,20250120"));
            SetMaps("cnr: 20171129,ceix 20250114,ceix 20501231,cnr");
            RunDaily("20250123", "20250220");

            CollectionAssert.AreEqual(new[] { "20250122" }, Subscription("CNR", "buy,20250120"));
            Assert.AreEqual(1, Universe("CEIX", "buy,20250120").Length);
        }

        [TestCase("20260601")]
        [TestCase("20260612")]
        public void RowOfTheDayOfALateRenameIsReadOnce(string start)
        {
            SetMaps("scvl: 19980102,scvl 20501231,scvl");
            Run("20260611", ("SCVL", "buy,20260610"));
            SetMaps("shoe: 19980102,scvl 20260611,scvl 20501231,shoe");
            foreach (var day in new[] { "20260612", "20260613", "20260614", "20260615" })
            {
                RunDaily(day, day);

                // One that starts on the day itself gets it once the old copy can go
                if (start == "20260601" || day != "20260612")
                {
                    CollectionAssert.AreEqual(new[] { "20260612" }, Subscription("SHOE", "buy,20260610", start), day);
                }
            }
        }

        [TestCase(true)]
        [TestCase(false)]
        public void RowRecoveredFromAFileAnotherCompanyOnceUsedKeepsItsCompany(bool refetched)
        {
            // CNR named another company on the row's own date
            SetMaps("bldg: 19980102,cnr 20221231,cnr 20501231,bldg", "cnr: 20171129,ceix 20250114,ceix 20501231,cnr");
            Run("20250115", file => file.StartsWith("cnr"), ("CEIX", "buy,20210329"));
            if (refetched)
            {
                Run("20250119", ("CEIX", "buy,20210329"));
            }
            RunDaily("20250120", "20250310");
            Run("20250311", ("CEIX", "buy,20210329"));
            RunDaily("20250312", "20250315");

            CollectionAssert.AreEqual(new[] { "20250116" }, Subscription("CNR", "buy,20210329"));
            Assert.AreEqual(1, Universe("CEIX", "buy,20210329").Length);
            Assert.AreEqual(1, Universe(null, "buy,20210329").Length);
        }

        [Test]
        public void RowSentAgainUnderItsCompanysLaterTickerAddsNothing()
        {
            SetMaps("meta: 20120518,fb 20220608,fb 20501231,meta");
            Run("20180507", Labeled("FB", "buy,20180501", "20180507"));
            RunDaily("20180508", "20180620");

            Run("20261215", Labeled("META", "buy,20180501", "20261214"));
            RunDaily("20261216", "20261220");
            Run("20261221", Labeled("META", "buy,20180501", "20261220"), Labeled("FB", "buy,20180501", "20261220"));

            CollectionAssert.AreEqual(new[] { "20180508" }, Subscription("META", "buy,20180501"));
            CollectionAssert.AreEqual(new[] { "20180508" }, Universe(null, "buy,20180501"));
        }

        [TestCase("tssi: 20240102,tssi 20501231,tssi", "TSSI")]
        [TestCase("onit: 19980102,ocn 20260401,ocn 20501231,tssi", "OCN")]
        public void TickerThatMapsMonthsLaterKeepsItsTickerRowAndReachesTheUniverseOnce(string map, string sid)
        {
            Run("20260417", ("TSSI", "buy,20260416"));
            RunDaily("20260418", "20260701");

            SetMaps(map);
            RunDaily("20260702", "20260815");

            CollectionAssert.AreEqual(new[] { "20260418" }, Subscription("TSSI", "buy,20260416"));
            CollectionAssert.AreEqual(new[] { "20260703" }, Universe(sid, "buy,20260416"));
        }

        [Test]
        public void MapsThatGiveACompanyAnotherIdentifierAddNothing()
        {
            SetMaps("hwm: 20161101,arnc 20200331,arnc 20501231,hwm");
            Run("20261108", ("HWM", "buy,20261102"));
            RunDaily("20261109", "20261201");

            SetMaps("hwm: 19980102,aa 20161031,aa 20200331,arnc 20501231,hwm");
            RunDaily("20261202", "20270115");
            Run("20270116", ("HWM", "buy,20261102"));
            RunDaily("20270117", "20270120");

            CollectionAssert.AreEqual(new[] { "20261109" }, Subscription("HWM", "buy,20261102"));
            CollectionAssert.AreEqual(new[] { "20261109" }, Universe(null, "buy,20261102"));
        }

        [Test]
        public void LedgerRebuiltAfterMapsGaveTheIdentifierToAnotherCompanyAddsNothing()
        {
            SetMaps("msgs: 20100210,msg 20150930,msg 20501231,msgs");
            Run("20260628", ("MSGS", "buy,20260618"));
            SetMaps("msgs: 20150917,msgs 20501231,msgs", "msge: 20100210,msg 20120930,msgs 20501231,msge");
            DeleteLedger();
            RunDaily("20261103", "20261220");

            CollectionAssert.AreEqual(new[] { "20260629" }, Subscription("MSGS", "buy,20260618"));
            CollectionAssert.AreEqual(new[] { "20260629" }, Universe(null, "buy,20260618"));
        }

        [Test]
        public void LedgerRebuiltBeforeMapsShowATickerSwapKeepsTheRowsCompany()
        {
            SetMaps("cr: 19980102,cr 20501231,cr");
            Run("20260706", ("CR", "buy,20260705"));
            DeleteLedger();
            RunDaily("20260707", "20260710");
            SetMaps("cxt: 19980102,cr 20260705,cr 20501231,cxt", "cr: 20260706,cr 20501231,cr");
            RunDaily("20260807", "20260910");

            CollectionAssert.AreEqual(new[] { "20260707" }, Subscription("CXT", "buy,20260705"));
            CollectionAssert.IsEmpty(Subscription("CR", "buy,20260705"));
            Assert.AreEqual(1, Universe(null, "buy,20260705").Length);
        }

        [TestCase("ticker", true)]
        [TestCase("ticker", false)]
        [TestCase("universe", true)]
        [TestCase("universe", false)]
        public void OutputMissingForWeeksIsPublishedOnce(string lost, bool ledgerPublished)
        {
            RunDaily("20260601", "20260610");
            Run("20260611", file => !file.StartsWith(lost == "ticker" ? "aapl" : "universe") && (ledgerPublished || !file.StartsWith('_')), ("AAPL", "buy,20260610"));

            // No run for 43 days, nor a refetch
            RunDaily("20260724", "20260910");

            var (ticker, universe) = lost == "ticker" ? ("20260725", "20260612") : ("20260612", "20260725");
            CollectionAssert.AreEqual(new[] { ticker }, Subscription("AAPL", "buy,20260610"));
            CollectionAssert.AreEqual(new[] { universe }, Universe("AAPL", "buy,20260610"));
        }

        [TestCase("dss: 19980102,dmc 20110801,dmc 20501231,dss", "fdp: 19980102,fdp 20260626,fdp 20501231,dmc", "FDP")]
        [TestCase("dss: 19980102,dmc 20110801,dmc 20501231,dss", null, null)]
        public void CompanyThatLeftTheTickerLongAgoIsNotTheOneMeant(string formerUser, string nextUser, string sid)
        {
            SetMaps(formerUser);
            Run("20260807", ("DMC", "buy,20260806"));
            CollectionAssert.AreEqual(new[] { "20260808" }, Days("dmc.csv", "buy,20260806"));
            CollectionAssert.IsEmpty(Days("dss.csv", "buy,20260806"));

            if (nextUser != null)
            {
                SetMaps(formerUser, nextUser);
            }
            RunDaily("20260808", "20260920");

            CollectionAssert.AreEqual(new[] { "20260808" }, Days("dmc.csv", "buy,20260806"));
            CollectionAssert.IsEmpty(Days("dss.csv", "buy,20260806"));
            CollectionAssert.AreEqual(nextUser == null ? [] : new[] { "20260809" }, Universe(sid, "buy,20260806"));
        }

        [TestCase("DSS", "DMC", "none")]
        [TestCase("DMC", "DSS", "none")]
        [TestCase("DSS", "DMC", "_")]
        [TestCase("DMC", "DSS", "_")]
        public void SameContentAsACompanyThatLeftTheTickerLongAgoStaysApart(string first, string second, string lost)
        {
            SetMaps("dss: 19980102,dmc 20110801,dmc 20501231,dss");
            Run("20260807", file => !file.StartsWith(lost), (first, "buy,20260806"), (second, "buy,20260806"));
            Run("20260808", (first, "buy,20260806"), (second, "buy,20260806"));
            Run("20260810", (first, "buy,20260806"), (second, "buy,20260806"));
            SetMaps("dss: 19980102,dmc 20110801,dmc 20501231,dss", "fdp: 19980102,fdp 20260626,fdp 20501231,dmc");
            RunDaily("20261130", "20270110");

            CollectionAssert.AreEqual(new[] { "20260808" }, Subscription("DSS", "buy,20260806"));
            CollectionAssert.AreEqual(new[] { "20260808" }, Subscription("DMC", "buy,20260806"));
            Assert.AreEqual(1, Universe("DMC", "buy,20260806").Length);
            CollectionAssert.AreEqual(new[] { "20261201" }, Universe("FDP", "buy,20260806"));
        }

        [TestCase("SRM", "TRON")]
        [TestCase("TRON", "SRM")]
        public void RowRelabeledAsTheMapsCorrectItsCompanysIdentifierAddsNothing(string first, string second)
        {
            SetMaps("tron: 20231003,srm 20250717,srm 20501231,tron");
            Run("20261209", (first, "buy,20250710", "20261208"));
            SetMaps("tron: 20230804,srm 20250717,srm 20501231,tron");
            Run("20261210", (second, "buy,20250710", "20261208"));
            RunDaily("20261211", "20261220");

            CollectionAssert.AreEqual(new[] { "20261210" }, Subscription("TRON", "buy,20250710"));
            CollectionAssert.AreEqual(new[] { "20261210" }, Universe(null, "buy,20250710"));
        }

        [TestCase("PRDO", "CECO")]
        [TestCase("CECO", "PRDO")]
        public void RowSentUnderTwoTickersKeepsItsCompanyWhenOneIsRelabeledLater(string first, string second)
        {
            SetMaps("prdo: 19980129,ceco 20200102,ceco 20501231,prdo", "ceco: 19980102,cece 20220105,cece 20501231,ceco");
            Run("20200726", (first, "buy,20200103", "20200726"), (second, "buy,20200103", "20200726"));
            // By this label CECO names the company that took it in 2022
            Run("20250521", ("CECO", "buy,20200103", "20250520"));
            RunDaily("20250522", "20250601");

            CollectionAssert.AreEqual(new[] { "20200727" }, Universe(null, "buy,20200103"));
            CollectionAssert.IsEmpty(Days("ceco.csv", "buy,20200103"));
        }

        [TestCase("none")]
        [TestCase("_")]
        [TestCase("wqlc")]
        public void DeliveredRowOfAnUnlistedTickerLeavesTheFileBeforeACompanyListsUnderIt(string lost)
        {
            SetMaps();
            Run("20261209", ("WQLC", "buy,20261204"));
            SetMaps("wqlc: 20261211,wqlc 20501231,wqlc");
            Run("20261210", file => !file.StartsWith(lost), ("WQLC", "buy,20261204"));
            RunDaily("20261211", "20270120");

            CollectionAssert.IsEmpty(Days("wqlc.csv", "buy,20261204"));
            CollectionAssert.IsEmpty(Subscription("WQLC", "buy,20261204", "20261205"));
        }

        [Test]
        public void TickerHandedOverReachesOnlyItsNewCompany([Values("20261208", "20261209", "20261210", "20261211")] string run, [Values] bool lateMaps)
        {
            string[] known = ["bn: 19980102,bam 20261209,bam 20501231,bn", "bam: 20221201,bamw 20261209,bamw 20501231,bam"];
            SetMaps(lateMaps ? ["bn: 19980102,bam 20501231,bam", "bam: 20221201,bamw 20501231,bamw"] : known);
            Run(run, ("BAMW", "buy,20261202"), ("BAM", "sell,20261202"));
            SetMaps(known);
            RunDaily($"{Date(run).AddDays(1):yyyyMMdd}", "20270115");

            Assert.AreEqual(1, Subscription("BAM", "buy,20261202", "20261201").Length);
            Assert.AreEqual(1, Subscription("BN", "sell,20261202", "20261201").Length);
            CollectionAssert.IsEmpty(Subscription("BN", "buy,20261202", "20261201"));
            CollectionAssert.IsEmpty(Subscription("BAM", "sell,20261202", "20261201"));
        }

        [TestCase(null)]
        [TestCase("IAC")]
        [TestCase("PPLI")]
        public void RowOfACompanyUnderTwoIdentifiersMovesToItsTicker(string resent)
        {
            SetMaps("iac: 20200701,iac 20501231,iac");
            Run("20260604", ("IAC", "buy,20260601", "20260603"));
            SetMaps("iac: 20200701,iac 20501231,iac", "ppli: 20210525,iac 20260603,iac 20501231,ppli");
            Run("20260605", ("IAC", "buy,20260601", "20260603"));
            SetMaps("ppli: 20210525,iac 20260603,iac 20501231,ppli", "ppli.1: 20200701,iac 20260603,iac 20501231,ppli");
            if (resent != null)
            {
                Run("20260608", (resent, "buy,20260601", "20260607"));
            }
            RunDaily("20260609", "20260720");

            CollectionAssert.AreEqual(new[] { "20260605" }, Subscription("PPLI", "buy,20260601"));
            CollectionAssert.AreEqual(new[] { "20260605" }, Universe(null, "buy,20260601"));
        }

        [TestCase("nano universe", "none")]
        [TestCase("nano", "universe")]
        [TestCase("universe", "nano")]
        [TestCase("_ nano universe", "none")]
        public void LostOutputReachesTheCompanyTheCorrectedMapsName(string lost, string delivered)
        {
            SetMaps("nano: 20200102,nano 20501231,nano");
            Run("20261123", file => !lost.Split(' ').Any(file.StartsWith), ("NANO", "buy,20261119"));
            // NANO's identifier was another company's
            SetMaps("onto: 20200102,nano 20261022,nano 20501231,onto", "nano: 20261023,nano 20501231,nano");
            Run("20261124", ("NANO", "buy,20261119"));
            RunDaily("20261125", "20270110");

            CollectionAssert.AreEqual(new[] { delivered == "nano" ? "20261124" : "20261125" }, Subscription("NANO", "buy,20261119"));
            CollectionAssert.IsEmpty(Days("onto.csv", "buy,20261119"));
            Assert.AreEqual(1, Universe(null, "buy,20261119").Length);
        }

        [Test]
        public void ClassShareNamedWithoutItsDotReachesItsCompany()
        {
            SetMaps("crd.a: 19980102,crda 20121231,crda 20501231,crd.a");
            Run("20261208", ("CRDA", "buy,20261204"));
            RunDaily("20261209", "20270120");

            CollectionAssert.AreEqual(new[] { "20261209" }, Subscription("CRD.A", "buy,20261204"));
            CollectionAssert.AreEqual(new[] { "20261209" }, Universe("CRDA", "buy,20261204"));
            CollectionAssert.IsEmpty(Days("crda.csv", "buy,20261204"));
        }

        [Test]
        public void TickerOfACompanyIsNotAnotherOnesClassShare()
        {
            SetMaps("crd.a: 19980102,crda 20121231,crda 20501231,crd.a", "crda: 20200102,crda 20501231,crda");
            Run("20261208", ("CRDA", "buy,20261204"));

            CollectionAssert.AreEqual(new[] { "20261209" }, Days("crda.csv", "buy,20261204"));
            CollectionAssert.IsEmpty(Days("crd.a.csv", "buy,20261204"));
        }

        [TestCase("none")]
        [TestCase("_")]
        [TestCase("wqlc")]
        public void DeliveredRowOfAnUnlistedTickerLeavesTheFileOfACompanyThatListsUnderIt(string lost)
        {
            SetMaps();
            Run("20261209", ("WQLC", "buy,20261204"));
            SetMaps("wqlc: 20261209,wqlc 20501231,wqlc");
            Run("20261210", file => !file.StartsWith(lost), ("WQLC", "buy,20261204"));
            if (lost != "wqlc")
            {
                CollectionAssert.IsEmpty(Subscription("WQLC", "buy,20261204"));
            }
            Run("20261211", ("WQLC", "buy,20261204"));
            RunDaily("20261212", "20270120");

            CollectionAssert.IsEmpty(Subscription("WQLC", "buy,20261204"));
            CollectionAssert.IsEmpty(Universe(null, "buy,20261204"));
        }

        [Test]
        public void StoreWithAnOldUniverseFileIsLeftAsItIs()
        {
            SetMaps();
            Run("20261207", ("AAPL", "tax,20261204"));
            File.WriteAllText(Path.Combine(_processed, "universe", "20261205.csv"), "AAPL R735QTJ8XC9X,AAPL,tax,50000.0");
            var queue = new QuiverDeliveryQueue(_output, _processed, row => QuiverDeliveryQueue.ParseDate(row.Split(',')[^1]));
            queue.Add("AAPL", "trade,20261207", Date("20261207"));

            Assert.IsFalse(queue.Publish(Date("20261208"), Date("20261208"), false, QuiverEquityMap.Load()));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void StoreWithRowsThatLackTheirOwnDateIsLeftAsItIs(bool maps)
        {
            if (!maps)
            {
                File.Delete(_maps);
            }
            File.WriteAllLines(Path.Combine(_processed, "aapl.csv"), ["20260120,tax,50000.0", "20260420,tax,50000.0", "20260720,tax,50000.0"]);
            var queue = new QuiverDeliveryQueue(_output, _processed, row => QuiverDeliveryQueue.ParseDate(row.Split(',')[^1]));
            queue.Add("AAPL", "trade,20261207", Date("20261207"));

            Assert.IsFalse(queue.Publish(Date("20261208"), Date("20261208"), false, QuiverEquityMap.Load()));
            Assert.IsFalse(Directory.Exists(_output));
        }

        [Test]
        public void CompanyRenamedDaysAgoIsStillNamedByItsOldTicker()
        {
            SetMaps("trln: 19980102,lab 20261208,lab 20501231,trln");
            Run("20261212", ("LAB", "buy,20261211"));
            RunDaily("20261213", "20270120");

            CollectionAssert.AreEqual(new[] { "20261213" }, Subscription("TRLN", "buy,20261211"));
            CollectionAssert.AreEqual(new[] { "20261213" }, Universe("LAB", "buy,20261211"));
        }

        [TestCase("20261123")]
        [TestCase("20260411")]
        [TestCase("20270105")]
        public void RowOfAnUnlistedTickerNeverReachesTheCompanyThatListsUnderItLater(string listing)
        {
            SetMaps("anss.1: 19980102,anss 20250717,anss", $"anss: {listing},anss 20501231,anss");
            Run("20261124", ("ANSS", "buy,20260410"));
            RunDaily("20261125", "20270131");

            CollectionAssert.IsEmpty(Subscription("ANSS", "buy,20260410"));
            CollectionAssert.IsEmpty(Universe(null, "buy,20260410"));
        }

        [Test]
        public void DeliveredRowKeepsItsCompanyWhenQuiverRelabelsIt()
        {
            SetMaps("xpro: 20130809,fi 20211001,fi 20501231,xpro", "fisv: 19980102,fisv 20230606,fisv 20501231,fi");
            Run("20211010", Labeled("FI", "buy,20211007", "20211009"));
            RunDaily("20211011", "20211120");

            Run("20261215", Labeled("FI", "buy,20211007", "20261214"));
            RunDaily("20261216", "20261220");

            CollectionAssert.AreEqual(new[] { "20211011" }, Subscription("XPRO", "buy,20211007"));
            CollectionAssert.AreEqual(new[] { "20211011" }, Universe(null, "buy,20211007"));
            CollectionAssert.IsEmpty(Days("fi.csv", "buy,20211007"));
        }

        [Test]
        public void LaterLabelNamesACompanyOnlyIfItWasListedThen()
        {
            SetMaps("ibdy: 20230623,ibdy 20501231,ibdy", "fisv: 19980102,fisv 20230606,fisv 20501231,fi");
            Run("20250521", Labeled("IBDY", "buy,20201210", "20250520"), Labeled("FI", "sell,20201210", "20250520"));

            CollectionAssert.IsEmpty(Universe(null, "buy,20201210"));
            CollectionAssert.AreEqual(new[] { "20250522" }, Universe("FISV", "sell,20201210"));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void MapOutageHoldsTheRowsOfAMappedStore(bool emptyArchive)
        {
            // Another company took CR the day CR became CXT
            SetMaps("cxt: 19980102,cr 20230403,cr 20501231,cxt", "cr: 20230404,cr 20501231,cr");
            RunDaily("20230401", "20230404");
            var maps = File.ReadAllBytes(_maps);
            if (emptyArchive)
            {
                File.WriteAllBytes(_maps, []);
            }
            else
            {
                File.Delete(_maps);
            }
            Run("20230405", ("CR", "buy,20230330"));
            CollectionAssert.IsEmpty(Days("cr.csv", "buy,20230330"));

            File.WriteAllBytes(_maps, maps);
            RunDaily("20230406", "20230520");

            CollectionAssert.AreEqual(new[] { "20230407" }, Subscription("CXT", "buy,20230330"));
            CollectionAssert.IsEmpty(Days("cr.csv", "buy,20230330"));
            CollectionAssert.AreEqual(new[] { "20230407" }, Universe("CR", "buy,20230330"));
        }

        [Test]
        public void MapOutageBeforeTheFirstMappedRowHoldsTheRows()
        {
            SetMaps("cxt: 19980102,cr 20230403,cr 20501231,cxt", "cr: 20230404,cr 20501231,cr");
            Run("20230404", ("ZZZZ", "buy,20230403"));
            var maps = File.ReadAllBytes(_maps);
            File.Delete(_maps);
            Run("20230405", ("CR", "buy,20230331"));
            CollectionAssert.IsEmpty(Days("cr.csv", "buy,20230331"));

            File.WriteAllBytes(_maps, maps);
            RunDaily("20230406", "20230520");
            CollectionAssert.IsEmpty(Subscription("CR", "buy,20230331"));
            CollectionAssert.AreEqual(new[] { "20230407" }, Subscription("CXT", "buy,20230331"));
        }

        [Test]
        public void StoreWithoutMapFilesPublishesTickerFilesAndItsFirstMapsFillTheUniverse()
        {
            File.Delete(_maps);
            // Lean's sample folder has map files, but no archive
            File.WriteAllText(Path.Combine(Path.GetDirectoryName(_maps), "aapl.csv"), "19980102,aapl,Q\n20501231,aapl,Q\n");
            Run("20230405", ("AAPL", "buy,20230404"), ("CR", "buy,20230330"));
            Run("20230406", ("AAPL", "buy,20230404"), ("AAPL", "sell,20230405"));

            CollectionAssert.AreEqual(new[] { "20230406,buy,20230404", "20230407,sell,20230405" }, File.ReadAllLines(Path.Combine(_processed, "aapl.csv")));
            CollectionAssert.AreEqual(new[] { "20230406" }, Days("cr.csv", "buy,20230330"));
            Assert.IsFalse(Directory.Exists(Path.Combine(_processed, "universe")));

            SetMaps("cxt: 19980102,cr 20230403,cr 20501231,cxt", "cr: 20230404,cr 20501231,cr");
            RunDaily("20230407", "20230520");
            CollectionAssert.AreEqual(new[] { "20230406" }, Subscription("AAPL", "buy,20230404"));
            CollectionAssert.AreEqual(new[] { "20230408" }, Universe("AAPL", "buy,20230404"));
            // CR's later company does not keep the row its file had
            CollectionAssert.IsEmpty(Subscription("CR", "buy,20230330"));
            CollectionAssert.AreEqual(new[] { "20230406" }, Subscription("CXT", "buy,20230330"));
            CollectionAssert.AreEqual(new[] { "20230408" }, Universe("CR", "buy,20230330"));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void SameContentOfTwoCompaniesThatUsedATickerStaysApart(bool ledgerPublished)
        {
            SetMaps("cxt: 19980102,cr 20230403,cr 20501231,cxt", "cr: 20230404,cr 20501231,cr");
            Run("20261202", file => ledgerPublished || !file.StartsWith('_'), ("CXT", "buy,20261201"));
            Run("20261203", ("CR", "buy,20261201"), ("CXT", "buy,20261201"));
            RunDaily("20261204", "20270115");

            CollectionAssert.AreEqual(new[] { "20261203" }, Subscription("CXT", "buy,20261201"));
            CollectionAssert.AreEqual(new[] { "20261204" }, Subscription("CR", "buy,20261201"));
            CollectionAssert.AreEqual(new[] { "20261203", "20261204" }, Universe(null, "buy,20261201"));
        }

        [Test]
        public void StoreThatLostItsLedgerAddsNothing()
        {
            SetMaps("cnr: 19980102,ceix 20261210,ceix 20501231,cnr", "cxt: 19980102,cr 20230403,cr 20501231,cxt");
            (string, string)[] rows = [("AAPL", "buy,20260801"), ("CEIX", "sell,20261210"), ("CXT", "buy,20261210"), ("ZZZZ", "buy,20261210")];
            Run("20261211", rows);
            DeleteLedger();
            var store = Store();

            Run("20270201", rows);
            RunDaily("20270202", "20270310");

            CollectionAssert.AreEqual(store, Store().Where(x => !x.Contains("uwhr") && !x.Contains("UWHR")));
        }

        [Test]
        public void TickerWithCommasIsPublishedOnce()
        {
            Run("20261211", ("WMT,SBUX", "buy,20261210"));
            Run("20261212", ("WMT,SBUX", "buy,20261210"));
            RunDaily("20261213", "20261215");

            CollectionAssert.AreEqual(new[] { "20261212" }, Days("wmt,sbux.csv", "buy,20261210"));
            Assert.AreEqual(1, Directory.GetFiles(_processed, "_*").SelectMany(File.ReadAllLines).Count(x => x.StartsWith("WMT")));
        }

        [Test]
        public void RunThatPublishesNothingIsRedoneByTheNext()
        {
            Run("20261211", file => file.StartsWith('_'), ("AAPL", "buy,20261210"), ("ZZZZ", "buy,20261210"));
            RunDaily("20261212", "20270120");

            CollectionAssert.AreEqual(new[] { "20261213" }, Subscription("AAPL", "buy,20261210"));
            CollectionAssert.AreEqual(new[] { "20261213" }, Universe("AAPL", "buy,20261210"));
            CollectionAssert.AreEqual(new[] { "20261213" }, Days("zzzz.csv", "buy,20261210"));
        }

        /// <summary>
        /// Publishes a set of map files: AAPL and the daily runs' UWHR, with the given "name: date,ticker ..." ones
        /// </summary>
        private void SetMaps(params string[] maps)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_maps));
            File.Delete(_maps);
            using (var zip = ZipFile.Open(_maps, ZipArchiveMode.Create))
            {
                foreach (var map in maps.Concat(["aapl: 19980102,aapl 20501231,aapl", "uwhr: 19980102,uwhr 20501231,uwhr"]).Select(x => x.Split(": ")))
                {
                    using var writer = new StreamWriter(zip.CreateEntry($"{map[0]}.csv").Open());
                    writer.Write(string.Concat(map[1].Split(' ').Select(x => $"{x},Q\n")));
                }
            }
        }

        private static (string, string, string) Labeled(string ticker, string row, string labeled) => (ticker, row, labeled);

        private void Run(string day, params (string Ticker, string Row)[] rows) => Run(day, _ => true, rows);

        private void Run(string day, Func<string, bool> published, params (string Ticker, string Row)[] rows) =>
            Run(day, published, [.. rows.Select(x => (x.Ticker, x.Row, (string)null))]);

        private void Run(string day, params (string Ticker, string Row, string Labeled)[] rows) => Run(day, _ => true, rows);

        /// <summary>
        /// A run whose rows become available the next day, and the publication of its files
        /// </summary>
        private void Run(string day, Func<string, bool> published, (string Ticker, string Row, string Labeled)[] rows)
        {
            var available = Date(day).AddDays(1);
            var queue = new QuiverDeliveryQueue(_output, _processed, row => QuiverDeliveryQueue.ParseDate(row.Split(',')[^1]));
            foreach (var (ticker, row, labeled) in rows)
            {
                queue.Add(ticker, row, Date(row[^8..]), labeled == null ? null : Date(labeled));
            }
            Assert.IsTrue(queue.Publish(available, available, false, QuiverEquityMap.Load()));
            foreach (var path in Directory.GetFiles(_output, "*.csv", SearchOption.AllDirectories))
            {
                var file = Path.GetRelativePath(_output, path);
                if (published(file))
                {
                    Directory.CreateDirectory(Path.GetDirectoryName(Path.Combine(_processed, file)));
                    File.Copy(path, Path.Combine(_processed, file), true);
                }
            }
            Directory.Delete(_output, true);
        }

        /// <summary>
        /// Daily runs that fetch only an unrelated row each
        /// </summary>
        private void RunDaily(string first, string last)
        {
            for (var date = Date(first); date <= Date(last); date = date.AddDays(1))
            {
                Run($"{date:yyyyMMdd}", ("UWHR", $"other,{date:yyyyMMdd}"));
            }
        }

        private void DeleteLedger()
        {
            foreach (var ledger in Directory.GetFiles(_processed, "_*"))
            {
                File.Delete(ledger);
            }
        }

        private string[] Ledger(string row) => [.. Directory.GetFiles(_processed, "_*").SelectMany(File.ReadAllLines).Where(x => x.EndsWith($",{row}"))];

        private string[] Days(string file, string row)
        {
            var path = Path.Combine(_processed, file);
            return File.Exists(path) ? [.. File.ReadAllLines(path).Where(x => x[9..] == row).Select(x => x[..8])] : [];
        }

        /// <summary>
        /// The days a backtest's subscription to the company now using a ticker gets a row, through Lean's reader and map events
        /// </summary>
        private string[] Subscription(string ticker, string row, string start = "20110101")
        {
            var company = QuiverEquityMap.Load().User(ticker, new DateTime(2027, 12, 31));
            var equity = new Symbol(SecurityIdentifier.Parse(company.Sid), ticker);
            var symbol = Symbol.CreateBase(typeof(DatedRow), equity, Market.USA);
            var config = new SubscriptionDataConfig(typeof(DatedRow), symbol, Resolution.Daily, TimeZones.Utc, TimeZones.Utc, false, false, false,
                isCustom: true, dataNormalizationMode: DataNormalizationMode.Raw);
            var security = new Security(symbol, SecurityExchangeHours.AlwaysOpen(TimeZones.Utc), new Cash(Currencies.USD, 0, 1),
                SymbolProperties.GetDefault(Currencies.USD), ErrorCurrencyConverter.Instance, RegisteredSecurityDataTypesProvider.Null, new SecurityCache());
            var request = new SubscriptionRequest(false, null, security, config, Date(start), new DateTime(2027, 6, 1));
            var dataProvider = new DefaultDataProvider();
            var maps = new LocalZipMapFileProvider();
            maps.Initialize(dataProvider);
            var factors = new LocalZipFactorFileProvider();
            factors.Initialize(maps, dataProvider);
            using var cache = new SingleEntryDataCacheProvider(dataProvider);
            using var reader = new SubscriptionDataReader(config, request, maps, factors, cache, dataProvider, null);
            DatedRow.Folder = _processed;
            var days = new List<string>();
            using var enumerator = CorporateEventEnumeratorFactory.CreateEnumerators(reader, config, factors, reader, maps, Date(start), new DateTime(2027, 6, 1));
            while (enumerator.MoveNext())
            {
                if (enumerator.Current is DatedRow current && current.Row == row)
                {
                    days.Add($"{current.EndTime:yyyyMMdd}");
                }
            }
            return [.. days];
        }

        /// <summary>
        /// A ticker file's row as the datasets read it: available at its date, the file by the ticker of the day
        /// </summary>
        public class DatedRow : BaseData
        {
            public static string Folder { get; set; }

            public string Row { get; set; }

            public override DateTime EndTime => Time.AddDays(1);

            public override bool RequiresMapping() => true;

            public override SubscriptionDataSource GetSource(SubscriptionDataConfig config, DateTime date, bool isLiveMode) =>
                new(Path.Combine(Folder, $"{config.MappedSymbol.ToLowerInvariant()}.csv"), SubscriptionTransportMedium.LocalFile, FileFormat.Csv);

            public override BaseData Reader(SubscriptionDataConfig config, string line, DateTime date, bool isLiveMode) =>
                new DatedRow { Symbol = config.Symbol, Time = Date(line[..8]).AddDays(-1), Row = line[9..] };
        }

        /// <summary>
        /// The universe files that select a row, for the security first listed under a ticker or any
        /// </summary>
        private string[] Universe(string firstTicker, string row)
        {
            var folder = Path.Combine(_processed, "universe");
            return Directory.Exists(folder)
                ? [.. Directory.GetFiles(folder).Order().SelectMany(file => File.ReadAllLines(file).Select(x => x.Split(',', 3))
                    .Where(x => x[2] == row && (firstTicker == null || x[0].StartsWith($"{firstTicker} "))).Select(_ => Path.GetFileNameWithoutExtension(file)))]
                : [];
        }

        private string[] Store() => [.. Directory.GetFiles(_processed, "*.csv", SearchOption.AllDirectories).Order()
            .Where(x => !Path.GetFileName(x).StartsWith('_')).SelectMany(file => File.ReadAllLines(file).Select(x => $"{Path.GetFileName(file)}:{x}"))];

        private static DateTime Date(string value) => DateTime.ParseExact(value, "yyyyMMdd", CultureInfo.InvariantCulture);
    }
}
