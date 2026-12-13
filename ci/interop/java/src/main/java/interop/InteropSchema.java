package interop;

import org.infinispan.protostream.GeneratedSchema;
import org.infinispan.protostream.annotations.ProtoSchema;

@ProtoSchema(
      includeClasses = {Product.class, Tagged.class},
      schemaFileName = "interop.proto",
      schemaFilePath = "proto/",
      schemaPackageName = "interop")
public interface InteropSchema extends GeneratedSchema {
}
