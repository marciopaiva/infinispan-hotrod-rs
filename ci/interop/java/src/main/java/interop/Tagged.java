package interop;

import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;
import org.infinispan.protostream.annotations.ProtoTypeId;

/** A message with a type id: ProtoStream identifies it by field 19, not 16. */
@ProtoTypeId(100001)
public class Tagged {
   @ProtoField(number = 1)
   final String label;

   @ProtoFactory
   public Tagged(String label) {
      this.label = label;
   }

   @Override
   public boolean equals(Object other) {
      return other instanceof Tagged t && java.util.Objects.equals(t.label, label);
   }

   @Override
   public int hashCode() {
      return java.util.Objects.hashCode(label);
   }

   @Override
   public String toString() {
      return "Tagged(" + label + ")";
   }
}
