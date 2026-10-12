-- Product catalogue: the operational source the lakehouse learns about via CDC
-- (handoff §7, D6). Runs once, on the first start of an empty Postgres volume;
-- database `turant` itself is created by POSTGRES_DB in compose.yaml.
--
-- Inclusion test for every column: some stage reads it. Each change to any
-- column becomes a change event that flows to bronze and then to SCD2, so a
-- column nobody reads is not free. Absent on purpose:
--   updated_at   competes with the CDC source timestamp, which §6 makes the
--                only authority for valid_from
--   stock        the shelf is the truth (§5.3); stock would make every sale a
--                CDC event
--   SKU weights  simulator traffic shape, not catalogue data (build step 5)

CREATE SCHEMA product_catalogue;

CREATE TABLE product_catalogue.store (
                                         store_id    TEXT PRIMARY KEY,   -- e.g. DEL-07
                                         store_name  TEXT NOT NULL,      -- console header
                                         city        TEXT NOT NULL       -- kept for the future city roll-up (§2)
);

-- Grain: one row per (sku, store). Matches bronze's upsert key (§8).
-- The PRIMARY KEY is required, not just a uniqueness nicety: Debezium keys
-- its change events by the table's primary key.
CREATE TABLE product_catalogue.product_price (
                                                 sku           TEXT          NOT NULL,
                                                 store_id      TEXT          NOT NULL REFERENCES product_catalogue.store (store_id),
                                                 product_name  TEXT          NOT NULL,   -- console pending_lines: readable when walking to a shelf
                                                 category      TEXT          NOT NULL,   -- for the deferred retrospective
                                                 price         NUMERIC(10,2) NOT NULL,   -- INR; exact decimal, never floating point
                                                 PRIMARY KEY (sku, store_id),
                                                 CONSTRAINT price_positive CHECK (price > 0),
                                                 CONSTRAINT category_known CHECK (category IN (
                                                                                               'sweets', 'dry_fruits', 'pooja', 'decor',
                                                                                               'dairy', 'snacks', 'beverages', 'staples'
                                                     ))
);

-- ---------------------------------------------------------------- seed ----

INSERT INTO product_catalogue.store (store_id, store_name, city) VALUES
    ('DEL-07', 'Lajpat Nagar', 'Delhi');

-- 51 SKUs across 8 categories. Generic names only (no brands, handoff §0).
-- SKU-MILK-1L at 64.00 and SKU-BREAD-WW at 45.00 match the worked example
-- in handoff §8. Every SKU is priced for every store row above.
INSERT INTO product_catalogue.product_price (sku, store_id, product_name, category, price)
SELECT v.sku, s.store_id, v.product_name, v.category, v.price
FROM (VALUES
          -- sweets
          ('SKU-KAJU-KATLI-500G',         'Kaju katli 500 g',                'sweets',      649.00),
          ('SKU-SOAN-PAPDI-500G',         'Soan papdi 500 g',                'sweets',      199.00),
          ('SKU-GULAB-JAMUN-1KG',         'Gulab jamun tin 1 kg',            'sweets',      299.00),
          ('SKU-RASGULLA-1KG',            'Rasgulla tin 1 kg',               'sweets',      279.00),
          ('SKU-MOTICHOOR-LADDU-500G',    'Motichoor laddu 500 g',           'sweets',      349.00),
          ('SKU-MILK-CAKE-500G',          'Milk cake 500 g',                 'sweets',      399.00),
          ('SKU-MITHAI-ASSORTED-1KG',     'Assorted mithai box 1 kg',        'sweets',      799.00),
          -- dry fruits
          ('SKU-ALMOND-500G',             'Almonds 500 g',                   'dry_fruits',  449.00),
          ('SKU-CASHEW-500G',             'Cashews 500 g',                   'dry_fruits',  599.00),
          ('SKU-RAISIN-250G',             'Raisins 250 g',                   'dry_fruits',  149.00),
          ('SKU-PISTACHIO-250G',          'Pistachios 250 g',                'dry_fruits',  399.00),
          ('SKU-WALNUT-250G',             'Walnut kernels 250 g',            'dry_fruits',  349.00),
          ('SKU-DRYFRUIT-GIFTBOX',        'Dry fruit gift box',              'dry_fruits',  999.00),
          -- pooja
          ('SKU-CLAY-DIYA-12',            'Clay diyas, pack of 12',          'pooja',        99.00),
          ('SKU-AGARBATTI-100',           'Agarbatti, 100 sticks',           'pooja',        79.00),
          ('SKU-CAMPHOR-100G',            'Camphor 100 g',                   'pooja',       119.00),
          ('SKU-COTTON-WICKS-200',        'Cotton wicks, pack of 200',       'pooja',        49.00),
          ('SKU-MARIGOLD-GARLAND',        'Marigold garland',                'pooja',        89.00),
          ('SKU-POOJA-THALI-SET',         'Pooja thali set',                 'pooja',       349.00),
          -- decor
          ('SKU-FAIRY-LIGHTS-10M',        'Fairy lights 10 m',               'decor',       299.00),
          ('SKU-RANGOLI-COLOURS-10',      'Rangoli colours, 10 shades',      'decor',       199.00),
          ('SKU-CANDLES-12',              'Candles, pack of 12',             'decor',       149.00),
          ('SKU-DOOR-TORAN',              'Door toran',                      'decor',       249.00),
          ('SKU-PAPER-LANTERN',           'Paper lantern',                   'decor',       179.00),
          ('SKU-LED-DIYA-6',              'LED diyas, pack of 6',            'decor',       349.00),
          -- dairy
          ('SKU-MILK-1L',                 'Toned milk 1 L',                  'dairy',        64.00),
          ('SKU-MILK-500ML',              'Toned milk 500 ml',               'dairy',        33.00),
          ('SKU-PANEER-200G',             'Paneer 200 g',                    'dairy',        95.00),
          ('SKU-GHEE-1L',                 'Ghee 1 L',                        'dairy',       649.00),
          ('SKU-CURD-400G',               'Curd 400 g',                      'dairy',        45.00),
          ('SKU-BUTTER-100G',             'Butter 100 g',                    'dairy',        58.00),
          ('SKU-KHOYA-250G',              'Khoya 250 g',                     'dairy',       120.00),
          -- snacks
          ('SKU-BHUJIA-400G',             'Bhujia 400 g',                    'snacks',      105.00),
          ('SKU-NAMKEEN-MIX-400G',        'Namkeen mixture 400 g',           'snacks',       99.00),
          ('SKU-CHIPS-SALTED-90G',        'Potato chips, salted 90 g',       'snacks',       40.00),
          ('SKU-CHIPS-MASALA-90G',        'Potato chips, masala 90 g',       'snacks',       40.00),
          ('SKU-MATHRI-200G',             'Mathri 200 g',                    'snacks',       80.00),
          ('SKU-CHAKLI-200G',             'Chakli 200 g',                    'snacks',       90.00),
          ('SKU-MAKHANA-ROASTED-100G',    'Roasted makhana 100 g',           'snacks',      149.00),
          -- beverages
          ('SKU-COLA-750ML',              'Cola 750 ml',                     'beverages',    45.00),
          ('SKU-COLA-2L',                 'Cola 2 L',                        'beverages',    99.00),
          ('SKU-ORANGE-JUICE-1L',         'Orange juice 1 L',                'beverages',   125.00),
          ('SKU-MANGO-DRINK-1200ML',      'Mango drink 1.2 L',               'beverages',    85.00),
          ('SKU-SODA-750ML',              'Soda 750 ml',                     'beverages',    25.00),
          ('SKU-COLD-COFFEE-200ML',       'Cold coffee 200 ml',              'beverages',    45.00),
          -- staples
          ('SKU-BREAD-WW',                'Whole wheat bread',               'staples',      45.00),
          ('SKU-BREAD-WHITE',             'White bread',                     'staples',      40.00),
          ('SKU-ATTA-5KG',                'Wheat atta 5 kg',                 'staples',     299.00),
          ('SKU-SUGAR-1KG',               'Sugar 1 kg',                      'staples',      52.00),
          ('SKU-BESAN-500G',              'Besan 500 g',                     'staples',      69.00),
          ('SKU-BASMATI-1KG',             'Basmati rice 1 kg',               'staples',     149.00)
     ) AS v (sku, product_name, category, price)
         CROSS JOIN product_catalogue.store AS s;