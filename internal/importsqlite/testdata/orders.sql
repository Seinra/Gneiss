CREATE TABLE "orders" ("id" INTEGER PRIMARY KEY, "item" TEXT, "qty" INTEGER);
CREATE INDEX "idx_orders_item" ON "orders"("item");
CREATE TABLE "shippers" ("code" TEXT, "name" TEXT);
