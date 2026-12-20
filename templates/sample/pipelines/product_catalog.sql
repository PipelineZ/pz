-- The products flow, independent of the orders chain. The read options of `products` (path, format,
-- column types) and the write options of `product_catalog` live in connections.yml.
INSERT INTO {{ sink('lake', 'product_catalog') }}
select
    id,
    name,
    price
from {{ source('raw', 'products') }}
