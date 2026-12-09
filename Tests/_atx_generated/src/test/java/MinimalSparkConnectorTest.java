import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.lang.reflect.Constructor;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.sources.v2.DataSourceOptions;
import org.apache.spark.sql.sources.v2.ReadSupport;
import org.apache.spark.sql.sources.v2.reader.DataSourceReader;
import org.apache.spark.sql.sources.v2.reader.InputPartition;
import org.apache.spark.sql.sources.v2.reader.InputPartitionReader;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * MinimalSparkConnector.java is a loose default-package file (not part of any Maven module) that
 * shares the class name Reader with SparkConnectorCSV.java, so it cannot be compiled alongside the
 * tests. Each run compiles the real, unmodified source file into a temp dir and loads it in an
 * isolated classloader; the Spark interfaces it implements come from the test classpath.
 */
class MinimalSparkConnectorTest {

    private static final String SOURCE_FILE = "MinimalSparkConnector.java";

    @TempDir
    static Path classesDir;

    private static ClassLoader sut;

    @BeforeAll
    static void compileSource() throws Exception {
        sut = ConnectorSource.compile(SOURCE_FILE, classesDir, MinimalSparkConnectorTest.class);
    }

    private static Object newInstance(String className, Class<?>[] types, Object... args) throws Exception {
        Constructor<?> ctor = sut.loadClass(className).getDeclaredConstructor(types);
        ctor.setAccessible(true);
        return ctor.newInstance(args);
    }

    private static DataSourceReader newReader(DataSourceOptions options) throws Exception {
        return (DataSourceReader) newInstance("Reader", new Class<?>[] {DataSourceOptions.class}, options);
    }

    @SuppressWarnings("unchecked")
    private static InputPartition<InternalRow> newPartition(int start, int end) throws Exception {
        return (InputPartition<InternalRow>) newInstance("SimpleInputPartition",
                new Class<?>[] {int.class, int.class}, start, end);
    }

    @SuppressWarnings("unchecked")
    private static InputPartitionReader<InternalRow> newPartitionReader(int start, int end) throws Exception {
        return (InputPartitionReader<InternalRow>) newInstance("SimpleInputPartitionReader",
                new Class<?>[] {int.class, int.class}, start, end);
    }

    private static ReadSupport newConnector() throws Exception {
        return (ReadSupport) newInstance("MinimalSparkConnector", new Class<?>[0]);
    }

    private static DataSourceOptions options() {
        Map<String, String> map = new HashMap<>();
        map.put("secretId", "my-secret");
        map.put("className", "MinimalSparkConnector");
        return new DataSourceOptions(map);
    }

    private static List<int[]> drain(InputPartitionReader<InternalRow> reader) throws Exception {
        List<int[]> rows = new ArrayList<>();
        while (reader.next()) {
            InternalRow row = reader.get();
            rows.add(new int[] {row.getInt(0), row.getInt(1)});
        }
        reader.close();
        return rows;
    }

    @Test
    void createReader_withOptions_returnsReaderWithIdValueSchema() throws Exception {
        DataSourceReader reader = newConnector().createReader(options());

        assertNotNull(reader);
        assertEquals("Reader", reader.getClass().getName());
        assertEquals(2, reader.readSchema().fields().length);
        assertEquals("id", reader.readSchema().fields()[0].name());
    }

    @Test
    void createReader_withNullOptions_returnsReader() throws Exception {
        DataSourceReader reader = newConnector().createReader(null);

        assertEquals("Reader", reader.getClass().getName());
        assertEquals(2, reader.planInputPartitions().size());
    }

    @Test
    void readSchema_returnsTwoIntegerColumns() throws Exception {
        StructType schema = newReader(options()).readSchema();

        StructField[] fields = schema.fields();
        assertEquals(2, fields.length);
        assertEquals("id", fields[0].name());
        assertEquals(DataTypes.IntegerType, fields[0].dataType());
        assertEquals("value", fields[1].name());
        assertEquals(DataTypes.IntegerType, fields[1].dataType());
    }

    @Test
    void planInputPartitions_returnsTwoPartitionsCoveringZeroToTen() throws Exception {
        List<InputPartition<InternalRow>> partitions = newReader(options()).planInputPartitions();

        assertEquals(2, partitions.size());
        assertEquals("SimpleInputPartition", partitions.get(0).getClass().getName());
        assertEquals("SimpleInputPartition", partitions.get(1).getClass().getName());

        List<int[]> first = drain(partitions.get(0).createPartitionReader());
        List<int[]> second = drain(partitions.get(1).createPartitionReader());
        assertEquals(5, first.size());
        assertEquals(0, first.get(0)[0]);
        assertEquals(4, first.get(4)[0]);
        assertEquals(5, second.size());
        assertEquals(5, second.get(0)[0]);
        assertEquals(9, second.get(4)[0]);
    }

    @Test
    void createPartitionReader_returnsReaderStartingAtPartitionStart() throws Exception {
        InputPartitionReader<InternalRow> reader = newPartition(3, 6).createPartitionReader();

        assertEquals("SimpleInputPartitionReader", reader.getClass().getName());
        List<int[]> rows = drain(reader);
        assertEquals(3, rows.size());
        assertEquals(3, rows.get(0)[0]);
        assertEquals(4, rows.get(1)[0]);
        assertEquals(5, rows.get(2)[0]);
    }

    @Test
    void next_advancesUntilEndIsReached() throws Exception {
        InputPartitionReader<InternalRow> reader = newPartitionReader(-1, 2);

        assertTrue(reader.next());
        assertTrue(reader.next());
        assertFalse(reader.next());
        assertFalse(reader.next());
    }

    @Test
    void get_returnsCurrentPositionAndItsNegation() throws Exception {
        InputPartitionReader<InternalRow> reader = newPartitionReader(6, 10);

        assertTrue(reader.next());
        InternalRow row = reader.get();

        assertEquals(2, row.numFields());
        assertEquals(7, row.getInt(0));
        assertEquals(-7, row.getInt(1));
    }

    @Test
    void close_leavesReaderStateUnchanged() throws Exception {
        InputPartitionReader<InternalRow> reader = newPartitionReader(0, 3);
        assertTrue(reader.next());

        reader.close();

        assertEquals(1, reader.get().getInt(0));
        assertTrue(reader.next());
        assertEquals(2, reader.get().getInt(0));
    }

    /** Locates and compiles a connector source file from GlueCustomConnectors/development/Spark. */
    static final class ConnectorSource {
        private static final String PROPERTY = "atx.spark.connector.dir";
        private static final String[] SEGMENTS = {"GlueCustomConnectors", "development", "Spark"};

        private ConnectorSource() {
        }

        static ClassLoader compile(String fileName, Path outDir, Class<?> anchor) throws Exception {
            Path source = locate(fileName, anchor);
            JavaCompiler javac = ToolProvider.getSystemJavaCompiler();
            assertNotNull(javac, "tests must run on a JDK (javax.tools compiler unavailable)");
            ByteArrayOutputStream diagnostics = new ByteArrayOutputStream();
            int rc = javac.run(null, diagnostics, diagnostics,
                    "-proc:none", "-nowarn", "-encoding", "UTF-8",
                    "-classpath", classpath(),
                    "-d", outDir.toString(),
                    source.toString());
            assertEquals(0, rc, "compiling " + source + " failed:\n"
                    + diagnostics.toString(StandardCharsets.UTF_8));
            Set<String> compiled = new LinkedHashSet<>();
            try (java.util.stream.Stream<Path> files = Files.list(outDir)) {
                files.map(p -> p.getFileName().toString())
                        .filter(n -> n.endsWith(".class"))
                        .forEach(n -> compiled.add(n.substring(0, n.length() - ".class".length())));
            }
            return new ChildFirstLoader(new URL[] {outDir.toUri().toURL()}, anchor.getClassLoader(), compiled);
        }

        private static Path locate(String fileName, Class<?> anchor) throws Exception {
            String configured = System.getProperty(PROPERTY);
            if (configured != null && Files.isRegularFile(Paths.get(configured).resolve(fileName))) {
                return Paths.get(configured).resolve(fileName);
            }
            Path dir = Paths.get(anchor.getProtectionDomain().getCodeSource().getLocation().toURI())
                    .toAbsolutePath();
            for (; dir != null; dir = dir.getParent()) {
                Path candidate = dir;
                for (String segment : SEGMENTS) {
                    candidate = candidate.resolve(segment);
                }
                candidate = candidate.resolve(fileName);
                if (Files.isRegularFile(candidate)) {
                    return candidate;
                }
            }
            fail("cannot locate " + fileName + " (set -D" + PROPERTY + " or run from inside the repo)");
            return null;
        }

        private static String classpath() throws Exception {
            Set<String> entries = new LinkedHashSet<>();
            String cp = System.getProperty("java.class.path", "");
            for (String e : cp.split(File.pathSeparator)) {
                if (!e.isEmpty()) {
                    entries.add(e);
                }
            }
            Class<?>[] anchors = {
                org.apache.spark.sql.sources.v2.DataSourceV2.class,
                org.apache.spark.sql.catalyst.InternalRow.class,
                org.apache.spark.sql.types.StructType.class,
                org.apache.spark.unsafe.types.UTF8String.class,
                scala.Product.class,
            };
            for (Class<?> c : anchors) {
                if (c.getProtectionDomain().getCodeSource() != null) {
                    entries.add(Paths.get(c.getProtectionDomain().getCodeSource().getLocation().toURI()).toString());
                }
            }
            return String.join(File.pathSeparator, entries);
        }
    }

    /** Loads the freshly compiled connector classes before asking the parent. */
    static final class ChildFirstLoader extends URLClassLoader {
        private final Set<String> own;

        ChildFirstLoader(URL[] urls, ClassLoader parent, Set<String> own) {
            super(urls, parent);
            this.own = own;
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!own.contains(name)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> c = findLoadedClass(name);
                if (c == null) {
                    c = findClass(name);
                }
                if (resolve) {
                    resolveClass(c);
                }
                return c;
            }
        }
    }
}
