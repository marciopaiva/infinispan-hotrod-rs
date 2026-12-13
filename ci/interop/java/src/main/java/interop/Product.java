package interop;

import org.infinispan.protostream.annotations.ProtoFactory;
import org.infinispan.protostream.annotations.ProtoField;

/** A message with no type id: ProtoStream names it in field 16. */
public class Product {
   @ProtoField(number = 1)
   final String name;

   @ProtoField(number = 2, defaultValue = "0")
   final int price;

   @ProtoFactory
   public Product(String name, int price) {
      this.name = name;
      this.price = price;
   }

   @Override
   public boolean equals(Object other) {
      return other instanceof Product p && p.price == price && java.util.Objects.equals(p.name, name);
   }

   @Override
   public int hashCode() {
      return java.util.Objects.hash(name, price);
   }

   @Override
   public String toString() {
      return "Product(" + name + ", " + price + ")";
   }
}
