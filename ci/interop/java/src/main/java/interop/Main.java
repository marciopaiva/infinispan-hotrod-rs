package interop;

import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.infinispan.client.hotrod.RemoteCache;
import org.infinispan.client.hotrod.RemoteCacheManager;
import org.infinispan.client.hotrod.configuration.ClientIntelligence;
import org.infinispan.client.hotrod.configuration.ConfigurationBuilder;
import org.infinispan.commons.configuration.StringConfiguration;
import org.infinispan.protostream.ProtobufUtil;
import org.infinispan.protostream.SerializationContext;

/**
 * The Java side of the interop tests in docs/adr/0043-protostream-interop.md
 * and docs/adr/0044-php-protostream.md.
 *
 * <pre>
 * vectors          print the bytes ProtoStream writes for each test value
 * write HOST:PORT        write the entries the other clients read (JAVA_ENTRIES)
 * read HOST:PORT [php]   read and query the entries the Rust side (or the PHP
 *                        extension) wrote (RUST_ENTRIES, PHP_ENTRIES)
 * </pre>
 *
 * The keys and values must match interop_* in hotrod-protocol/tests/live_server.rs
 * and ci/interop/php/interop.php.
 */
public final class Main {
   static final String CACHE = "interop";
   static final String CACHE_CONFIG =
         "<distributed-cache><encoding media-type=\"application/x-protostream\"/></distributed-cache>";

   static final Map<Object, Object> JAVA_ENTRIES = new LinkedHashMap<>();
   static final Map<Object, Object> RUST_ENTRIES = new LinkedHashMap<>();
   static final Map<Object, Object> PHP_ENTRIES = new LinkedHashMap<>();

   static {
      JAVA_ENTRIES.put("java-product", new Product("from-java", 11));
      JAVA_ENTRIES.put(42, new Product("java-int-key", 12));
      JAVA_ENTRIES.put(4_200_000_000L, new Product("java-long-key", 13));
      JAVA_ENTRIES.put("java-tagged", new Tagged("java-type-id"));

      RUST_ENTRIES.put("rust-product", new Product("from-rust", 21));
      RUST_ENTRIES.put(43, new Product("rust-int-key", 22));
      RUST_ENTRIES.put(4_300_000_000L, new Product("rust-long-key", 23));
      RUST_ENTRIES.put("rust-tagged", new Tagged("rust-type-id"));

      PHP_ENTRIES.put("php-product", new Product("from-php", 31));
      PHP_ENTRIES.put(44, new Product("php-int-key", 32));
      PHP_ENTRIES.put(4_400_000_000L, new Product("php-long-key", 33));
      PHP_ENTRIES.put("php-tagged", new Tagged("php-type-id"));
   }

   public static void main(String[] args) throws Exception {
      switch (args.length == 0 ? "" : args[0]) {
         case "vectors" -> vectors();
         case "write" -> write(args[1]);
         case "read" -> read(args[1], args.length > 2 ? args[2] : "rust");
         default -> {
            System.err.println("usage: vectors | write HOST:PORT | read HOST:PORT [rust|php]");
            System.exit(2);
         }
      }
      // The client's Netty threads outlive close() under exec:java.
      System.exit(0);
   }

   static SerializationContext context() {
      SerializationContext ctx = ProtobufUtil.newSerializationContext();
      InteropSchema schema = new InteropSchemaImpl();
      schema.registerSchema(ctx);
      schema.registerMarshallers(ctx);
      return ctx;
   }

   static void vectors() throws Exception {
      SerializationContext ctx = context();
      Map<String, Object> values = new LinkedHashMap<>();
      values.put("string_k3", "k3");
      values.put("string_empty", "");
      values.put("string_unicode", "ação 東京");
      values.put("int_0", 0);
      values.put("int_1", 1);
      values.put("int_neg1", -1);
      values.put("int_min", Integer.MIN_VALUE);
      values.put("int_max", Integer.MAX_VALUE);
      values.put("long_0", 0L);
      values.put("long_neg1", -1L);
      values.put("long_min", Long.MIN_VALUE);
      values.put("long_max", Long.MAX_VALUE);
      values.put("long_4300000000", 4_300_000_000L);
      values.put("bool_true", true);
      values.put("bool_false", false);
      values.put("double_1_5", 1.5d);
      values.put("double_neg_zero", -0.0d);
      values.put("float_2_5", 2.5f);
      values.put("bytes_empty", new byte[0]);
      values.put("bytes_1_2_255", new byte[] {1, 2, (byte) 255});
      values.put("product_wrapped_7", new Product("wrapped", 7));
      values.put("product_empty", new Product("", 0));
      values.put("tagged_typed_id", new Tagged("typed-id"));
      for (Map.Entry<String, Object> e : values.entrySet()) {
         byte[] bytes = ProtobufUtil.toWrappedByteArray(ctx, e.getValue());
         System.out.println(e.getKey() + " " + HexFormat.of().formatHex(bytes));
      }
      System.out.println("schema " + new InteropSchemaImpl().getProtoFile().replace("\n", "\\n"));
   }

   static RemoteCacheManager connect(String server) {
      String user = System.getenv().getOrDefault("INFINISPAN_USER", "testuser");
      String pass = System.getenv().getOrDefault("INFINISPAN_PASS", "testpass");
      ConfigurationBuilder builder = new ConfigurationBuilder();
      builder.addServers(server)
            .clientIntelligence(ClientIntelligence.BASIC)
            .security().authentication().username(user).password(pass).saslMechanism("SCRAM-SHA-512");
      builder.addContextInitializer(new InteropSchemaImpl());
      return new RemoteCacheManager(builder.build());
   }

   static RemoteCache<Object, Object> cache(RemoteCacheManager manager) {
      InteropSchema schema = new InteropSchemaImpl();
      manager.getCache("___protobuf_metadata").put(schema.getProtoFileName(), schema.getProtoFile());
      manager.administration().getOrCreateCache(CACHE, new StringConfiguration(CACHE_CONFIG));
      // The instance administration() returns cannot query.
      return manager.getCache(CACHE);
   }

   static void write(String server) {
      try (RemoteCacheManager manager = connect(server)) {
         RemoteCache<Object, Object> cache = cache(manager);
         JAVA_ENTRIES.forEach(cache::put);
         System.out.println("java wrote " + JAVA_ENTRIES.size() + " entries");
      }
   }

   static void read(String server, String writer) {
      Map<Object, Object> entries = writer.equals("php") ? PHP_ENTRIES : RUST_ENTRIES;
      int failures = 0;
      try (RemoteCacheManager manager = connect(server)) {
         RemoteCache<Object, Object> cache = cache(manager);
         for (Map.Entry<Object, Object> e : entries.entrySet()) {
            Object actual = cache.get(e.getKey());
            boolean ok = Objects.equals(actual, e.getValue());
            System.out.println((ok ? "ok   " : "FAIL ") + "get " + describe(e.getKey()) + " = " + actual);
            failures += ok ? 0 : 1;
         }
         List<Product> found = cache.<Product>query("FROM interop.Product WHERE name LIKE '" + writer + "-%' OR name = 'from-" + writer + "' ORDER BY price").list();
         List<Object> expected = entries.values().stream().filter(v -> v instanceof Product).toList();
         boolean ok = found.equals(expected);
         System.out.println((ok ? "ok   " : "FAIL ") + "query = " + found);
         failures += ok ? 0 : 1;
      }
      if (failures > 0) {
         System.exit(1);
      }
   }

   static String describe(Object key) {
      return key.getClass().getSimpleName() + " " + key;
   }
}
