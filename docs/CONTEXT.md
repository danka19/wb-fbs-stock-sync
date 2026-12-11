# Domain context

- FBS inventory belongs to a seller warehouse and a product size. The warehouse CSV labels route through configuration. Barcode matching yields a WB size ID before planning the quantity.
- An assembly order represents a unit for fulfillment. A supply groups compatible orders. Chestny ZNAK marking is bound to the exact product variant, with one reserved serial per order.
- Readback confirms the observed result. A transport failure after sending a write does not establish whether the server applied it. Keep durable intent until the outcome is known.
- Keep a separate SQLite database per seller and API environment. Within a seller database, stock history remains isolated by warehouse.
