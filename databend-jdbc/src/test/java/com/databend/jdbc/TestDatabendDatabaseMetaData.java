package com.databend.jdbc;

import com.vdurmont.semver4j.Semver;
import org.testng.Assert;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.assertNull;

@Test(timeOut = 10000)
public class TestDatabendDatabaseMetaData {
    private static void assertTableMetadata(ResultSet rs)
            throws SQLException {
        ResultSetMetaData metadata = rs.getMetaData();
        assertEquals(metadata.getColumnCount(), 10);

        assertEquals(metadata.getColumnLabel(1).toUpperCase(Locale.US), "TABLE_CAT");
        assertEquals(metadata.getColumnType(1), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(2).toUpperCase(Locale.US), "TABLE_SCHEM");
        assertEquals(metadata.getColumnType(2), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(3).toUpperCase(Locale.US), "TABLE_NAME");
        assertEquals(metadata.getColumnType(3), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(4).toUpperCase(Locale.US), "TABLE_TYPE");
        assertEquals(metadata.getColumnType(4), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(5).toUpperCase(Locale.US), "REMARKS");
        assertEquals(metadata.getColumnType(5), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(6).toUpperCase(Locale.US), "TYPE_CAT");
        assertEquals(metadata.getColumnType(6), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(7).toUpperCase(Locale.US), "TYPE_SCHEM");
        assertEquals(metadata.getColumnType(7), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(8).toUpperCase(Locale.US), "TYPE_NAME");
        assertEquals(metadata.getColumnType(8), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(9).toUpperCase(Locale.US), "SELF_REFERENCING_COL_NAME");
        assertEquals(metadata.getColumnType(9), Types.VARCHAR);

        assertEquals(metadata.getColumnLabel(10).toUpperCase(Locale.US), "REF_GENERATION");
        assertEquals(metadata.getColumnType(10), Types.VARCHAR);
    }

    @BeforeTest(groups = {"IT"})
    public void setUp()
            throws SQLException {
        // create table
        try (Connection c = Utils.createConnection()) {
            c.createStatement().execute("drop table if exists test_column_meta");
            c.createStatement().execute("drop table if exists decimal_test");
            c.createStatement().execute("drop table if exists decimal_test_1");
            c.createStatement().execute("drop table if exists test_comment");
            c.createStatement().execute("drop view if exists v_test_comment");
            c.createStatement().execute("create table test_column_meta (nu1 uint8 null, u1 uint8, u2 uint16, u3 uint32, u4 uint64, i1 int8, i2 int16, i3 int32, i4 int64, f1 float32, f2 float64, s1 string,d1 date, d2 datetime, v1 variant, a1 array(int64), t1 Tuple(x Int64, y Int64 NULL)) engine = fuse");
            c.createStatement().execute("create table decimal_test (a decimal(4,2))");
            c.createStatement().execute("create table decimal_test_1 (a decimal(15,12))");
            c.createStatement().execute("create table test_comment (a int comment 'test comment')");
            c.createStatement().execute("create view v_test_comment as select * from test_comment");
        }
        // json data
    }

    @Test(groups = {"IT"})
    public void testVersion() throws SQLException {
        try (Connection c = Utils.createConnection()) {
            DatabaseMetaData metaData = c.getMetaData();
            int major = metaData.getDriverMajorVersion();
            int minor = metaData.getDriverMinorVersion();
            if (Compatibility.driverVersion != null) {
                assertEquals(major, (int) Compatibility.driverVersion.getMajor());
                assertEquals(minor, (int) Compatibility.driverVersion.getMinor());
            } else {
                assertEquals(major, 0);
                assertEquals(minor, 4);
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetUrl() throws SQLException {
        try (Connection c = Utils.createConnection()) {
            DatabaseMetaData metaData = c.getMetaData();
            String url = metaData.getURL();
            String expected = "jdbc:databend://http://localhost:" + Utils.port;
            String queryResultFormat = System.getenv("DATABEND_JDBC_TEST_QUERY_RESULT_FORMAT");
            if (queryResultFormat != null && !queryResultFormat.trim().isEmpty()) {
                expected += "?query_result_format=" + queryResultFormat.trim().toLowerCase();
            }
            Assert.assertEquals(url, expected);
        }
    }

    @Test(groups = {"IT"})
    public void testGetDatabaseProductName()
            throws Exception {
        try (Connection connection = Utils.createConnection()) {
            DatabaseMetaData metaData = connection.getMetaData();
            assertEquals(metaData.getDatabaseProductName(), "Databend");
        }
    }

    @Test(groups = {"IT"})
    public void testGetDatabaseProductVersion()
            throws Exception {
        try (Connection connection = Utils.createConnection()) {
            DatabaseMetaData metaData = connection.getMetaData();
            float majorVersion = (float) metaData.getDatabaseMajorVersion() / 10;
            int minorVersion = metaData.getDatabaseMinorVersion();
            String checkVersion = String.format(Locale.ROOT, "v%.1f.%d", majorVersion, minorVersion);
            Assert.assertTrue(metaData.getDatabaseProductVersion().contains(checkVersion));

            if (Compatibility.serverCapability.streamingLoad && Compatibility.driverCapability.streamingLoad) {
                Semver ver = (Semver)  Compatibility.invokeMethodNoArg(connection, "getServerVersion");
                if (ver != null) {
                    String semver = "v" + ver.toString();
                    Assert.assertTrue(semver.startsWith(checkVersion), semver);
                    Assert.assertNotNull(Compatibility.invokeMethodNoArg(connection, "getServerCapability"));
                }
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetUserName()
            throws Exception {
        try (Connection connection = Utils.createConnection()) {
            DatabaseMetaData metaData = connection.getMetaData();
            Assert.assertTrue(metaData.getUserName().contains("databend"));
        }
    }

    @Test(groups = {"IT"})
    public void testGetTables() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            try (ResultSet rs = connection.getMetaData().getTables(null, null, null, null)) {
                assertTableMetadata(rs);
                // test for view
                boolean foundView = false;
                while (rs.next()) {
                    if ("v_test_comment".equals(rs.getString(3))) {
                        foundView = true;
                        break;
                    }
                }
                Assert.assertTrue(foundView, "can not found view [v_test_comment]");
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetSchemas() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            DatabaseMetaData metaData = connection.getMetaData();
            try (ResultSet rs = metaData.getSchemas()) {
                ResultSetMetaData metaData1 = rs.getMetaData();
                assertEquals(metaData1.getColumnCount(), 2);
            }
            try (ResultSet rs = metaData.getCatalogs()) {
                ResultSetMetaData metaData1 = rs.getMetaData();
                assertEquals(metaData1.getColumnCount(), 1);
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetColumns() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            try (ResultSet rs = connection.getMetaData().getColumns(null, null, null, null)) {
                assertEquals(rs.getMetaData().getColumnCount(), 24);
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetTablesForMissingNameReturnsEmptyResult() throws Exception {
        try (Connection connection = Utils.createConnection();
             ResultSet rs = connection.getMetaData().getTables(null, null, "table_missing_for_metadata_test", null)) {
            assertTableMetadata(rs);
            assertFalse(rs.next());
        }
    }

    @Test(groups = {"IT"})
    public void testGetColumnsForMissingTableReturnsEmptyResult() throws Exception {
        try (Connection connection = Utils.createConnection();
             ResultSet rs = connection.getMetaData().getColumns(null, null, "table_missing_for_metadata_test", null)) {
            assertEquals(rs.getMetaData().getColumnCount(), 24);
            assertFalse(rs.next());
        }
    }

    @Test(groups = {"IT"})
    public void testComment() throws SQLException {
        try (Connection connection = Utils.createConnection()) {
            try (ResultSet rs = connection.getMetaData().getColumns("default", "default", "test_comment", null)) {
                while (rs.next()) {
                    String tableSchem = rs.getString("table_schem");
                    String tableName = rs.getString("table_name");
                    String columnName = rs.getString("COLUMN_NAME");
                    String remarks = rs.getString("remarks");
//                    Assert.assertEquals(remarks, "'test comment'");
                    System.out.println(tableSchem + " " + tableName + " " + columnName + " " + remarks);
                }
            }
        }
    }

    @Test(groups = {"IT"})
    public void testColumnsMeta() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            try (ResultSet rs = connection.getMetaData().getColumns("default", "default", "trino_sjh", null)) {
                while (rs.next()) {
                    String tableCat = rs.getString("table_cat");
                    String tableSchem = rs.getString("table_schem");
                    String tableName = rs.getString("table_name");
                    String columnName = rs.getString("COLUMN_NAME");
                    int dataType = rs.getInt("data_type");
                    String columnType = rs.getString("type_name");
                    System.out.println(tableCat + " " + tableSchem + " " + tableName + " " + columnName + " " + dataType + " " + columnType);
                }
            }
            System.out.println("====================================");
            try (ResultSet rs = connection.getMetaData().unwrap(DatabendDatabaseMetaData.class).getColumns(null, "default", "test_column_meta", new String[]{"v1", "u1"})) {
                while (rs.next()) {
                    String tableSchem = rs.getString("table_schem");
                    String tableName = rs.getString("table_name");
                    String columnName = rs.getString("COLUMN_NAME");
                    int dataType = rs.getInt("data_type");
                    String columnType = rs.getString("type_name");
                    System.out.println(tableSchem + " " + tableName + " " + columnName + " " + dataType + " " + columnType);
                }
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetColumnTypesBySelectEmpty() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            ResultSet rs = connection.createStatement().executeQuery("select * from test_column_meta where 1=2");
            ResultSetMetaData metaData = rs.getMetaData();
            assertEquals(metaData.getColumnCount(), 17);
            for (int i = 1; i <= metaData.getColumnCount(); i++) {
                System.out.println(metaData.getColumnLabel(i) + " " + metaData.getColumnTypeName(i));
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetColumnTypeWithDecimal() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            ResultSet rs = connection.createStatement().executeQuery("select * from decimal_test");
            ResultSetMetaData metaData = rs.getMetaData();

            int decimalSqlType = metaData.getColumnType(1);
            String columnName = metaData.getColumnName(1);
            int precision = metaData.getPrecision(1);
            int scale = metaData.getScale(1);
            assertEquals(decimalSqlType, Types.DECIMAL);
            assertEquals(columnName, "a");
            assertEquals(precision, 4);
            assertEquals(scale, 2);
        }
    }

    @Test(groups = {"IT"})
    public void testGetObjectWithDecimal() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            connection.createStatement().execute("insert into decimal_test values(1.2)");
            ResultSet rs = connection.createStatement().executeQuery("select * from decimal_test");
            while (rs.next()) {
                assertTrue(rs.getObject(1) instanceof BigDecimal);
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetBigDecimal() throws Exception {
        String bigDecimalStr = "123.456789012345";
        String scaleBigDecimalStr = "123.46";
        String columnLabel = "a";
        try (Connection connection = Utils.createConnection()) {
            connection.createStatement().execute(String.format("insert into decimal_test_1 values(%s)", bigDecimalStr));
            ResultSet rs = connection.createStatement().executeQuery("select * from decimal_test_1");
            while (rs.next()) {
                // get BigDecimal using columnIndex
                BigDecimal value = rs.getBigDecimal(1);
                Assert.assertEquals(value.stripTrailingZeros().toPlainString(), bigDecimalStr);

                // get BigDecimal using columnLabel
                value = rs.getBigDecimal(columnLabel);
                Assert.assertEquals(value.stripTrailingZeros().toPlainString(), bigDecimalStr);

                // get BigDecimal using column index + scale （No longer recommended）
                value = rs.getBigDecimal(1, 2);
                Assert.assertEquals(value.stripTrailingZeros().toPlainString(), scaleBigDecimalStr);

                // get BigDecimal using columnLabel + scale （No longer recommended）
                value = rs.getBigDecimal(columnLabel, 2);
                Assert.assertEquals(value.stripTrailingZeros().toPlainString(), scaleBigDecimalStr);

                // get BigDecimal with scale using index （recommended）
                value = rs.getBigDecimal(1);
                value = value.setScale(2, RoundingMode.HALF_UP);
                Assert.assertEquals(value.stripTrailingZeros().toPlainString(), scaleBigDecimalStr);

                // get BigDecimal with scale using columnLabel + scale （recommended）
                value = rs.getBigDecimal(columnLabel);
                value = value.setScale(2, RoundingMode.HALF_UP);
                Assert.assertEquals(value.stripTrailingZeros().toPlainString(), scaleBigDecimalStr);

            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetPrimaryKeys() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            try (ResultSet rs = connection.getMetaData().getPrimaryKeys(null, null, null)) {
                assertEquals(rs.getMetaData().getColumnCount(), 6);
            }
        }
    }

    @Test(groups = {"IT"})
    public void testTableTypes() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            DatabaseMetaData metaData = connection.getMetaData();
            try (ResultSet rs = metaData.getTableTypes()) {
                assertEquals(rs.getMetaData().getColumnCount(), 1);
                List<String> totalTableTypes = new ArrayList<>();
                while (rs.next()) {
                    totalTableTypes.add(rs.getString(1));
                }
                assertEquals(totalTableTypes.size(), 3);
                assertTrue(totalTableTypes.contains("TABLE"));
                assertTrue(totalTableTypes.contains("VIEW"));
                assertTrue(totalTableTypes.contains("SYSTEM TABLE"));
            }
        }
    }

    @Test(groups = {"IT"})
    public void testGetFunctions() throws Exception {
        try (Connection connection = Utils.createConnection()) {
            try (ResultSet rs = connection.getMetaData().getFunctions(null, null, "abs")) {
                ResultSetMetaData metadata = rs.getMetaData();
                assertEquals(metadata.getColumnCount(), 6);

                assertEquals(metadata.getColumnLabel(1).toUpperCase(Locale.US), "FUNCTION_CAT");
                assertEquals(metadata.getColumnType(1), Types.VARCHAR);

                assertEquals(metadata.getColumnLabel(2).toUpperCase(Locale.US), "FUNCTION_SCHEMA");
                assertEquals(metadata.getColumnType(2), Types.VARCHAR);

                assertEquals(metadata.getColumnLabel(3).toUpperCase(Locale.US), "FUNCTION_NAME");
                assertEquals(metadata.getColumnType(3), Types.VARCHAR);

                assertEquals(metadata.getColumnLabel(4).toUpperCase(Locale.US), "REMARKS");
                assertEquals(metadata.getColumnType(4), Types.VARCHAR);

                assertEquals(metadata.getColumnLabel(5).toUpperCase(Locale.US), "FUNCTION_TYPE");
                assertEquals(metadata.getColumnType(5), Types.TINYINT);

                assertEquals(metadata.getColumnLabel(6).toUpperCase(Locale.US), "SPECIFIC_NAME");
                assertEquals(metadata.getColumnType(6), Types.VARCHAR);
            }
        }
    }

    @Test(groups = {"IT"}, timeOut = 60000)
    public void testMetadataSearchPatterns() throws SQLException {
        String prefix = "jdbcmeta" + UUID.randomUUID().toString().replace("-", "");
        String[] names = {prefix + "\\name", prefix + "_name", prefix + "%name"};
        try (Connection connection = Utils.createConnection(); Statement stmt = connection.createStatement()) {
            DatabaseMetaData metadata = connection.getMetaData();
            String escape = metadata.getSearchStringEscape();
            try {
                for (String name : names) {
                    stmt.execute("CREATE TABLE `" + name + "` (id INT)");
                }
                for (String name : names) {
                    String pattern = prefix + escape + name.substring(prefix.length());
                    assertTableNames(metadata, pattern, name);
                    try (ResultSet rows = metadata.getColumns(null, null, pattern, "id")) {
                        assertTrue(rows.next(), pattern);
                        assertEquals(rows.getString(3), name);
                        assertEquals(rows.getString(4), "id");
                        assertFalse(rows.next(), pattern);
                    }
                }
                assertTableNames(metadata, prefix + "_name", names[1]);
                try (ResultSet rows = metadata.getColumns(null, null, names[1], null)) {
                    assertTrue(rows.next());
                    assertEquals(rows.getString(3), names[1]);
                    assertFalse(rows.next());
                }
                assertTableNames(metadata, prefix + "%", names);
                assertTableNames(metadata, prefix + escape + "_%", names[1]);
            } finally {
                for (String name : names) {
                    stmt.execute("DROP TABLE IF EXISTS `" + name + "`");
                }
            }
        }
    }

    private static void assertTableNames(DatabaseMetaData metadata, String pattern, String... expected) throws SQLException {
        Set<String> actual = new HashSet<>();
        try (ResultSet rows = metadata.getTables(null, null, pattern, null)) {
            while (rows.next()) {
                actual.add(rows.getString(3));
            }
        }
        assertEquals(actual, new HashSet<>(Arrays.asList(expected)), pattern);
    }

    @Test
    public void testLikeString() {
        assertNull(DatabendDatabaseMetaData.stringColumnLike("col_name", null));
        assertNull(DatabendDatabaseMetaData.stringColumnLike("col_name", ""));
        assertEquals(DatabendDatabaseMetaData.stringColumnLike("col_name", "%"), "col_name LIKE '%'");
        assertEquals(DatabendDatabaseMetaData.stringColumnLike("col_name", "test%"), "col_name LIKE 'test%'");
        assertEquals(DatabendDatabaseMetaData.stringColumnLike("col_name", "test"), "col_name = 'test'");
    }
}
