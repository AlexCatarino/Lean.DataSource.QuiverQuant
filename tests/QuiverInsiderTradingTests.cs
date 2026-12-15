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
using System.Linq;
using Newtonsoft.Json;
using NodaTime;
using NUnit.Framework;
using QuantConnect.Data;
using QuantConnect.DataProcessing;
using QuantConnect.DataSource;
using QuantConnect.DataSource.QuiverQuant;

namespace QuantConnect.DataLibrary.Tests
{
    [TestFixture]
    public class QuiverInsiderTradingTests
    {
        [Test]
        public void JsonRoundTrip()
        {
            var expected = CreateNewInstance();
            var type = expected.GetType();
            var serialized = JsonConvert.SerializeObject(expected);
            var result = JsonConvert.DeserializeObject(serialized, type);

            AssertAreEqual(expected, result);
        }

        [Test]
        public void Clone()
        {
            var expected = CreateNewInstance();
            var result = expected.Clone();

            AssertAreEqual(expected, result);
        }

        [Test]
        public void Reader_ParsesCompactFormat()
        {
            var symbol = new Symbol(SecurityIdentifier.Parse("AAPL R735QTJ8XC9X"), "AAPL");
            var config = CreateConfig(symbol);
            var factory = new QuiverInsiderTrading();
            var line = "20260508,20260507093000,20260507,P,150.25,100,500,A,D,John Smith,CEO,T,T,F,";

            var result = (QuiverInsiderTrading)factory.Reader(config, line, new DateTime(2026, 5, 8), false);

            Assert.AreEqual(symbol, result.Symbol);
            Assert.AreEqual(new DateTime(2026, 5, 7), result.Time);
            Assert.AreEqual(new DateTime(2026, 5, 8), result.EndTime);
            Assert.AreEqual(new DateTime(2026, 5, 7), result.Date);
            Assert.AreEqual(new DateTime(2026, 5, 7, 9, 30, 0), result.FileDate);
            Assert.AreEqual(TransactionCode.Purchase, result.TransactionCode);
            Assert.AreEqual(150.25m, result.PricePerShare);
            Assert.AreEqual(100m, result.Shares);
            Assert.AreEqual(500m, result.SharesOwnedFollowing);
            Assert.AreEqual(AcquiredDisposedCode.Acquired, result.AcquiredDisposedCode);
            Assert.AreEqual(OwnershipType.Direct, result.DirectOrIndirectOwnership);
            Assert.AreEqual("John Smith", result.Name);
            Assert.AreEqual("CEO", result.OfficerTitle);
            Assert.AreEqual(true, result.IsDirector);
            Assert.AreEqual(true, result.IsOfficer);
            Assert.AreEqual(false, result.IsTenPercentOwner);
            Assert.IsNull(result.IsOther);
        }

        // Rows written before every row carried its filing time left csv[1] (fileDate) empty
        [TestCase("20260508,,20260507,S,275,1534,13366,D,D,Jane Doe,CFO,,T,,", TestName = "Reader_EmptyFileDateFallsBackToAvailableDate")]
        [TestCase("20260508,,20260507,P,150.25,100,500,A,D,CEO,T,T,F,", TestName = "Reader_EmptyFileDateFallsBackToAvailableDateInLegacyRow")]
        public void Reader_EmptyFileDateFallsBackToAvailableDate(string line)
        {
            var symbol = new Symbol(SecurityIdentifier.Parse("AAPL R735QTJ8XC9X"), "AAPL");
            var config = CreateConfig(symbol);
            var factory = new QuiverInsiderTrading();

            var result = (QuiverInsiderTrading)factory.Reader(config, line, new DateTime(2026, 5, 8), false);

            Assert.AreEqual(new DateTime(2026, 5, 8), result.FileDate);
            Assert.AreEqual(new DateTime(2026, 5, 7), result.Time);
            Assert.AreEqual(new DateTime(2026, 5, 8), result.EndTime);
            Assert.AreEqual(new DateTime(2026, 5, 7), result.Date);
        }

        [Test]
        public void Reader_EmptyDateFallsBackToAvailableMinusOne()
        {
            var symbol = new Symbol(SecurityIdentifier.Parse("AAPL R735QTJ8XC9X"), "AAPL");
            var config = CreateConfig(symbol);
            var factory = new QuiverInsiderTrading();
            // csv[2] (Date) is empty — Reader falls back to the available date minus one
            var line = "20260508,,,,,1717,40879,,,Jane Doe,,,,,";

            var result = (QuiverInsiderTrading)factory.Reader(config, line, new DateTime(2026, 5, 8), false);

            Assert.AreEqual(new DateTime(2026, 5, 7), result.Date);
            Assert.AreEqual(new DateTime(2026, 5, 8), result.FileDate);
        }

        [Test]
        public void Reader_EmptyOptionalFieldsAreNull()
        {
            var symbol = new Symbol(SecurityIdentifier.Parse("AAPL R735QTJ8XC9X"), "AAPL");
            var config = CreateConfig(symbol);
            var factory = new QuiverInsiderTrading();
            // All optional numerics/booleans empty
            var line = "20260508,,20260507,M,,1717,40879,A,D,,,,,,";

            var result = (QuiverInsiderTrading)factory.Reader(config, line, new DateTime(2026, 5, 8), false);

            Assert.AreEqual(TransactionCode.ExerciseOrConversionExempt, result.TransactionCode);
            Assert.IsNull(result.PricePerShare);
            Assert.AreEqual(1717m, result.Shares);
            Assert.AreEqual(40879m, result.SharesOwnedFollowing);
            Assert.AreEqual(string.Empty, result.Name);
            Assert.AreEqual(string.Empty, result.OfficerTitle);
            Assert.IsNull(result.IsDirector);
            Assert.IsNull(result.IsOfficer);
            Assert.IsNull(result.IsTenPercentOwner);
            Assert.IsNull(result.IsOther);
        }

        [Test]
        public void UniverseReader_ReturnsTheWrittenFilingTime()
        {
            var factory = new QuiverInsiderTradingUniverse();
            var line = "AAPL R735QTJ8XC9X,AAPL,20260507093000,20260507,P,150.25,100,500,A,D,John Smith,CEO,T,T,F,";

            var result = (QuiverInsiderTradingUniverse)factory.Reader(null, line, new DateTime(2026, 5, 8), false);

            Assert.AreEqual(new DateTime(2026, 5, 7, 9, 30, 0), result.FileDate);
            Assert.AreEqual(new DateTime(2026, 5, 8), result.EndTime);
        }

        [Test]
        public void UniverseReader_ParsesCompactFormat()
        {
            var factory = new QuiverInsiderTradingUniverse();
            // csv[0]=sid, csv[1]=ticker, csv[2]=fileDate(empty -> fallback), csv[3]=Date, csv[4]=TransactionCode, ...
            var line = "AAPL R735QTJ8XC9X,AAPL,,20260507,P,150.25,100,500,A,D,John Smith,CEO,T,T,F,";

            var result = (QuiverInsiderTradingUniverse)factory.Reader(null, line, new DateTime(2026, 5, 8), false);

            Assert.AreEqual("AAPL", result.Symbol.Value);
            Assert.AreEqual(new DateTime(2026, 5, 7), result.Time);
            Assert.AreEqual(new DateTime(2026, 5, 8), result.EndTime);
            Assert.AreEqual(new DateTime(2026, 5, 8), result.FileDate);
            Assert.AreEqual(new DateTime(2026, 5, 7), result.Date);
            Assert.AreEqual(TransactionCode.Purchase, result.TransactionCode);
            Assert.AreEqual(150.25m, result.PricePerShare);
            Assert.AreEqual(AcquiredDisposedCode.Acquired, result.AcquiredDisposedCode);
            Assert.AreEqual(OwnershipType.Direct, result.DirectOrIndirectOwnership);
            Assert.AreEqual("John Smith", result.Name);
            Assert.AreEqual("CEO", result.OfficerTitle);
            Assert.AreEqual(150.25m, result.Value);
        }

        [Test]
        public void Reader_ParsesLegacyRowWithoutName()
        {
            var symbol = new Symbol(SecurityIdentifier.Parse("AAPL R735QTJ8XC9X"), "AAPL");
            var config = CreateConfig(symbol);
            var factory = new QuiverInsiderTrading();
            var line = "20210804,,20210514,G,0,4010.0,324164.0,D,D,SVP GC and Secretary,F,T,F,F";

            var result = (QuiverInsiderTrading)factory.Reader(config, line, new DateTime(2021, 8, 4), false);

            Assert.AreEqual(new DateTime(2021, 8, 3), result.Time);
            Assert.AreEqual(new DateTime(2021, 5, 14), result.Date);
            Assert.AreEqual(TransactionCode.Gift, result.TransactionCode);
            Assert.AreEqual(4010m, result.Shares);
            Assert.AreEqual(324164m, result.SharesOwnedFollowing);
            Assert.AreEqual(AcquiredDisposedCode.Disposed, result.AcquiredDisposedCode);
            Assert.AreEqual(OwnershipType.Direct, result.DirectOrIndirectOwnership);
            Assert.IsNull(result.Name);
            Assert.AreEqual("SVP GC and Secretary", result.OfficerTitle);
            Assert.AreEqual(false, result.IsDirector);
            Assert.AreEqual(true, result.IsOfficer);
            Assert.AreEqual(false, result.IsTenPercentOwner);
            Assert.AreEqual(false, result.IsOther);
        }

        [Test]
        public void UniverseReader_ParsesLegacyRowWithoutName()
        {
            var factory = new QuiverInsiderTradingUniverse();
            var line = "ADI R735QTJ8XC9X,ADI,,20210601,M,57.29,1830.0,29428.0,A,D,President & CEO,T,T,F,F";

            var result = (QuiverInsiderTradingUniverse)factory.Reader(null, line, new DateTime(2021, 6, 2), false);

            Assert.AreEqual("ADI", result.Symbol.Value);
            Assert.AreEqual(new DateTime(2021, 6, 1), result.Date);
            Assert.AreEqual(TransactionCode.ExerciseOrConversionExempt, result.TransactionCode);
            Assert.AreEqual(57.29m, result.PricePerShare);
            Assert.AreEqual(AcquiredDisposedCode.Acquired, result.AcquiredDisposedCode);
            Assert.IsNull(result.Name);
            Assert.AreEqual("President & CEO", result.OfficerTitle);
            Assert.AreEqual(true, result.IsDirector);
            Assert.AreEqual(true, result.IsOfficer);
            Assert.AreEqual(false, result.IsTenPercentOwner);
            Assert.AreEqual(false, result.IsOther);
        }

        // Issue #12: rows of another layout left in the 2026-07-31 files
        [Test]
        public void ReadersSkipRowsOfAnotherLayoutAndReadTheNextOne()
        {
            var symbol = new Symbol(SecurityIdentifier.Parse("AAPL R735QTJ8XC9X"), "AAPL");
            var factory = new QuiverInsiderTrading();
            var universeFactory = new QuiverInsiderTradingUniverse();

            Assert.IsNull(factory.Reader(CreateConfig(symbol), "20260731,Example Person,100,10,150", new DateTime(2026, 7, 31), false));
            Assert.IsNull(universeFactory.Reader(null, "AAPL R735QTJ8XC9X,AAPL,Example Person,100,10,150", new DateTime(2026, 7, 31), false));

            var row = (QuiverInsiderTrading)factory.Reader(CreateConfig(symbol), "20260801,,20260730,P,150.25,100,500,A,D,John Smith,CEO,T,T,F,", new DateTime(2026, 8, 1), false);
            var universeRow = (QuiverInsiderTradingUniverse)universeFactory.Reader(null, "AAPL R735QTJ8XC9X,AAPL,,20260730,P,150.25,100,500,A,D,John Smith,CEO,T,T,F,", new DateTime(2026, 8, 1), false);
            Assert.AreEqual("John Smith", row.Name);
            Assert.AreEqual("John Smith", universeRow.Name);
        }

        private static SubscriptionDataConfig CreateConfig(Symbol symbol)
        {
            return new SubscriptionDataConfig(
                typeof(QuiverInsiderTrading), symbol, Resolution.Daily,
                DateTimeZone.Utc, DateTimeZone.Utc, false, false, false);
        }

        [TestCase("abc123:msft\"", ExpectedResult = new string[] {"MSFT"})]
        [TestCase("AAPL+", ExpectedResult = new string[] {"AAPL"})]
        [TestCase("AAPL-", ExpectedResult = new string[] {"AAPL"})]
        [TestCase("AAPL=", ExpectedResult = new string[] {"AAPL"})]
        [TestCase("GOOG|C", ExpectedResult = new string[] {"GOOG"})]
        [TestCase("A_", ExpectedResult = new string[] {"A"})]
        [TestCase("CRDA CRDB", ExpectedResult = new string[] {"CRDA", "CRDB"})]
        [TestCase("AAPL", ExpectedResult = new string[] {"AAPL"})]
        public string[] TryNormalizeDefunctTicker(string rawTicker)
        {
            var testDownloader = new TestDownloader();
            return testDownloader.TestTryNormalizeDefunctTicker(rawTicker);
        }

        private void AssertAreEqual(object expected, object result, bool filterByCustomAttributes = false)
        {
            foreach (var propertyInfo in expected.GetType().GetProperties())
            {
                // we skip Symbol which isn't protobuffed
                if (filterByCustomAttributes && propertyInfo.CustomAttributes.Count() != 0)
                {
                    Assert.AreEqual(propertyInfo.GetValue(expected), propertyInfo.GetValue(result));
                }
            }
            foreach (var fieldInfo in expected.GetType().GetFields())
            {
                Assert.AreEqual(fieldInfo.GetValue(expected), fieldInfo.GetValue(result));
            }
        }

        private BaseData CreateNewInstance()
        {
            return new QuiverInsiderTrading
            {
                Symbol = Symbol.Empty,
                Time = DateTime.Today,
                DataType = MarketDataType.Base,
                Date = DateTime.Today,
                FileDate = DateTime.Today,
                TransactionCode = TransactionCode.Purchase,
                Shares = 0.0m,
                PricePerShare = 0.0m,
                SharesOwnedFollowing = 0.0m,
                AcquiredDisposedCode = AcquiredDisposedCode.Acquired,
                DirectOrIndirectOwnership = OwnershipType.Direct,
                Name = "John Smith",
                OfficerTitle = "CEO",
                IsDirector = false,
                IsOfficer = true,
                IsTenPercentOwner = false,
                IsOther = false,
            };
        }

        public class TestDownloader : QuiverInsiderTradingDataDownloader
        {
            public TestDownloader()
                : base()
            {
            }

            public string[] TestTryNormalizeDefunctTicker(string rawTicker)
            {
                TryNormalizeDefunctTicker(rawTicker, out var tickerList);
                return tickerList;
            }
        }
    }
}