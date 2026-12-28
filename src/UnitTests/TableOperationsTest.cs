using System;
using Gemstone.Data.Model;
using Gemstone.Expressions.Evaluator;
using Gemstone.Expressions.Model;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace Gemstone.Data.UnitTests
{
    [TestClass]
    public class TableOperationsTest
    {
        public class ExpressionModel
        {
            [PrimaryKey(true)]
            public int ID { get; set; }

            [DefaultValueExpression("40 + 2")]
            public int Value { get; set; }
        }

        [TestMethod]
        public void TestValueExpressionsCompileOnFirstUse()
        {
            int initialCount = TypeRegistry.GeneratedContextTypeCount;

            // Creates the table operations instance that queries also use
            Func<ExpressionModel> newRecord = TableOperations<ExpressionModel>.NewRecordFunction();

            Assert.AreEqual(initialCount, TypeRegistry.GeneratedContextTypeCount, "Value expressions were compiled before they were used");

            ExpressionModel record = newRecord();

            Assert.IsNotNull(record);
            Assert.AreEqual(42, record.Value);
            Assert.IsTrue(TypeRegistry.GeneratedContextTypeCount > initialCount);
        }
    }
}
