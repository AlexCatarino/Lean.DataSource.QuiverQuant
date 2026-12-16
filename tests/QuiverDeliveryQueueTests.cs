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
using QuantConnect.DataProcessing;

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
            // The file of CR's company on that day never had the row
            CollectionAssert.AreEqual(new[] { "20230408" }, Subscription("CXT", "buy,20230330"));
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
            foreach (var ledger in Directory.GetFiles(_processed, "_*"))
            {
                File.Delete(ledger);
            }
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
            var queue = new QuiverDeliveryQueue(_output, _processed, row => Date(row[^8..]));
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

        private string[] Days(string file, string row)
        {
            var path = Path.Combine(_processed, file);
            return File.Exists(path) ? [.. File.ReadAllLines(path).Where(x => x[9..] == row).Select(x => x[..8])] : [];
        }

        /// <summary>
        /// The days a subscription to the company now using a ticker gets a row: it reads the file of its ticker of each day
        /// </summary>
        private string[] Subscription(string ticker, string row)
        {
            var company = QuiverEquityMap.Load().User(ticker, new DateTime(2027, 12, 31));
            return [.. Directory.GetFiles(_processed, "*.csv").Select(Path.GetFileName).Where(x => !x.StartsWith('_'))
                .SelectMany(file => Days(file, row).Where(day => $"{company.Ticker(Date(day))}.csv".Equals(file, StringComparison.OrdinalIgnoreCase))).Order()];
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
