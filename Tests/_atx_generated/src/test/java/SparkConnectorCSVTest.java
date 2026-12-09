import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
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

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.regions.DefaultAwsRegionProviderChain;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3Client;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.GetObjectRequest;
import com.amazonaws.services.s3.model.S3Object;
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
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

/**
 * SparkConnectorCSV.java is a loose default-package file (not part of any Maven module) that
 * shares the class name Reader with MinimalSparkConnector.java, so it cannot be compiled alongside
 * the tests. Each run compiles the real, unmodified source file into a temp dir and loads it in an
 * isolated classloader; Spark and AWS SDK types come from the test classpath, so Mockito's static
 * and construction mocks of the SDK apply to the connector code.
 */
class SparkConnectorCSVTest {

    private static final String SOURCE_FILE = "SparkConnectorCSV.java";
    private static final String BUCKET = "my-bucket";
    private static final String PATH = "data/part";

    @TempDir
    static Path classesDir;

    private static ClassLoader sut;

    @BeforeAll
    static void compileSource() throws Exception {
        sut = ConnectorSource.compile(SOURCE_FILE, classesDir, SparkConnectorCSVTest.class);
    }

    private static Object newInstance(String className, Class<?>[] types, Object... args) throws Exception {
        Constructor<?> ctor = sut.loadClass(className).getDeclaredConstructor(types);
        ctor.setAccessible(true);
        try {
            return ctor.newInstance(args);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            throw e;
        }
    }

    private static Field field(Object target, String name) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    private static Object getField(Object target, String name) throws Exception {
        return field(target, name).get(target);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        field(target, name).set(target, value);
    }

    private static ReadSupport newConnector() throws Exception {
        return (ReadSupport) newInstance("SparkConnectorCSV", new Class<?>[0]);
    }

    private static DataSourceReader newReader(DataSourceOptions options) throws Exception {
        return (DataSourceReader) newInstance("Reader", new Class<?>[] {DataSourceOptions.class}, options);
    }

    @SuppressWarnings("unchecked")
    private static InputPartition<InternalRow> newPartition(int fileId, String bucket, String path)
            throws Exception {
        return (InputPartition<InternalRow>) newInstance("JavaSimpleInputPartition",
                new Class<?>[] {int.class, String.class, String.class}, fileId, bucket, path);
    }

    @SuppressWarnings("unchecked")
    private static InputPartitionReader<InternalRow> newPartitionReader(int fileId, String bucket, String path)
            throws Exception {
        return (InputPartitionReader<InternalRow>) newInstance("JavaSimpleInputPartitionReader",
                new Class<?>[] {int.class, String.class, String.class}, fileId, bucket, path);
    }

    private static DataSourceOptions options() {
        Map<String, String> map = new HashMap<>();
        map.put("bucket", BUCKET);
        map.put("path", PATH);
        return new DataSourceOptions(map);
    }

    @FunctionalInterface
    private interface S3Body {
        void run(AmazonS3 s3) throws Exception;
    }

    /** Runs body with AmazonS3Client.builder() and the region chain faked; every getObject
     *  returns an S3 object whose content is the given CSV text. */
    private static void withFakeS3(String csv, S3Body body) throws Exception {
        AmazonS3ClientBuilder builder = mock(AmazonS3ClientBuilder.class);
        AmazonS3 s3 = mock(AmazonS3.class);
        when(builder.withCredentials(any(AWSCredentialsProvider.class))).thenReturn(builder);
        when(builder.withRegion(anyString())).thenReturn(builder);
        when(builder.withForceGlobalBucketAccessEnabled(true)).thenReturn(builder);
        when(builder.build()).thenReturn(s3);
        when(s3.getObject(any(GetObjectRequest.class))).thenAnswer(inv -> {
            S3Object obj = new S3Object();
            obj.setObjectContent(new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)));
            return obj;
        });
        try (MockedStatic<AmazonS3Client> statics = mockStatic(AmazonS3Client.class);
             MockedConstruction<DefaultAwsRegionProviderChain> regions = mockConstruction(
                     DefaultAwsRegionProviderChain.class,
                     (m, ctx) -> when(m.getRegion()).thenReturn("us-east-1"))) {
            statics.when(AmazonS3Client::builder).thenReturn(builder);
            body.run(s3);
        }
    }

    /** A partition reader built against the fake S3, then pointed at in-memory CSV. */
    private static InputPartitionReader<InternalRow> readerOver(String csv) throws Exception {
        List<InputPartitionReader<InternalRow>> holder = new ArrayList<>();
        withFakeS3("", s3 -> holder.add(newPartitionReader(1, BUCKET, PATH)));
        InputPartitionReader<InternalRow> reader = holder.get(0);
        setField(reader, "reader", new BufferedReader(new StringReader(csv)));
        return reader;
    }

    @Test
    void createReader_withBucketAndPath_returnsReaderWithCsvSchema() throws Exception {
        DataSourceReader reader = newConnector().createReader(options());

        assertNotNull(reader);
        assertEquals("Reader", reader.getClass().getName());
        assertEquals("name", reader.readSchema().fields()[0].name());
        assertEquals(2, reader.planInputPartitions().size());
    }

    @Test
    void createReader_withoutBucketOption_throws() throws Exception {
        ReadSupport connector = newConnector();
        DataSourceOptions noBucket = new DataSourceOptions(new HashMap<>());

        assertThrows(RuntimeException.class, () -> connector.createReader(noBucket));
    }

    @Test
    void readSchema_returnsNameStringAndIdInt() throws Exception {
        StructType schema = newReader(options()).readSchema();

        StructField[] fields = schema.fields();
        assertEquals(2, fields.length);
        assertEquals("name", fields[0].name());
        assertEquals(DataTypes.StringType, fields[0].dataType());
        assertEquals("id", fields[1].name());
        assertEquals(DataTypes.IntegerType, fields[1].dataType());
    }

    @Test
    void planInputPartitions_returnsPartitionsForFilesOneAndTwo() throws Exception {
        List<InputPartition<InternalRow>> partitions = newReader(options()).planInputPartitions();

        assertEquals(2, partitions.size());
        assertEquals("JavaSimpleInputPartition", partitions.get(0).getClass().getName());
        assertEquals("JavaSimpleInputPartition", partitions.get(1).getClass().getName());

        withFakeS3("a,1\n", s3 -> {
            for (InputPartition<InternalRow> p : partitions) {
                p.createPartitionReader().close();
            }
            ArgumentCaptor<GetObjectRequest> req = ArgumentCaptor.forClass(GetObjectRequest.class);
            verify(s3, times(2)).getObject(req.capture());
            List<GetObjectRequest> all = req.getAllValues();
            assertEquals(BUCKET, all.get(0).getBucketName());
            assertEquals("data/part1.csv", all.get(0).getKey());
            assertEquals(BUCKET, all.get(1).getBucketName());
            assertEquals("data/part2.csv", all.get(1).getKey());
        });
    }

    @Test
    void createPartitionReader_readsCsvObjectFromS3() throws Exception {
        withFakeS3("alice,1\nbob,2\n", s3 -> {
            InputPartitionReader<InternalRow> reader = newPartition(7, BUCKET, PATH).createPartitionReader();

            assertEquals("JavaSimpleInputPartitionReader", reader.getClass().getName());
            List<String> names = new ArrayList<>();
            List<Integer> ids = new ArrayList<>();
            while (reader.next()) {
                InternalRow row = reader.get();
                names.add(row.getUTF8String(0).toString());
                ids.add(row.getInt(1));
            }
            reader.close();

            assertEquals(List.of("alice", "bob"), names);
            assertEquals(List.of(1, 2), ids);
            ArgumentCaptor<GetObjectRequest> req = ArgumentCaptor.forClass(GetObjectRequest.class);
            verify(s3).getObject(req.capture());
            assertEquals("data/part7.csv", req.getValue().getKey());
        });
    }

    @Test
    void next_returnsTrueForEachLineThenFalse() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("x,1\ny,2\n");

        assertTrue(reader.next());
        assertEquals("x,1", getField(reader, "line"));
        assertTrue(reader.next());
        assertEquals("y,2", getField(reader, "line"));
        assertFalse(reader.next());
        assertNull(getField(reader, "line"));
    }

    @Test
    void next_whenReadLineThrowsIOException_wrapsInRuntimeException() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("");
        BufferedReader failing = mock(BufferedReader.class);
        IOException boom = new IOException("stream broken");
        when(failing.readLine()).thenThrow(boom);
        setField(reader, "reader", failing);

        RuntimeException ex = assertThrows(RuntimeException.class, reader::next);

        assertSame(boom, ex.getCause());
    }

    @Test
    void next_throwsRuntimeExceptionCarryingIOExceptionMessage() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("");
        setField(reader, "reader", new BufferedReader(new StringReader("ignored")) {
            @Override
            public String readLine() throws IOException {
                throw new IOException("read failed");
            }
        });

        RuntimeException ex = assertThrows(RuntimeException.class, reader::next);

        assertTrue(ex.getCause() instanceof IOException);
        assertEquals("read failed", ex.getCause().getMessage());
    }

    @Test
    void get_parsesNameAndIntegerId() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("carol,42\n");
        assertTrue(reader.next());

        InternalRow row = reader.get();

        assertEquals(2, row.numFields());
        assertEquals("carol", row.getUTF8String(0).toString());
        assertEquals(42, row.getInt(1));
    }

    @Test
    void close_closesReaderAndClearsIt() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("a,1\n");
        BufferedReader underlying = mock(BufferedReader.class);
        setField(reader, "reader", underlying);

        reader.close();

        verify(underlying).close();
        assertNull(getField(reader, "reader"));
    }

    @Test
    void close_whenReaderNotNull_closesUnderlyingStream() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("a,1\n");
        BufferedReader open = (BufferedReader) getField(reader, "reader");
        assertNotNull(open);

        reader.close();

        assertNull(getField(reader, "reader"));
        assertThrows(IOException.class, open::readLine);
    }

    @Test
    void close_whenReaderNull_doesNothing() throws Exception {
        InputPartitionReader<InternalRow> reader = readerOver("a,1\n");
        reader.close();
        assertNull(getField(reader, "reader"));

        reader.close();

        assertNull(getField(reader, "reader"));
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
                AmazonS3.class,
                com.amazonaws.auth.DefaultAWSCredentialsProviderChain.class,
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
