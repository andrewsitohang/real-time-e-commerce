select *
from (values
    ('"A+g="'::jsonb, 10.00),
    ('"/Bg="'::jsonb, -10.00),
    ('{"scale":2,"value":"BOI="}'::jsonb, 12.50),
    ('{"scale":3,"value":"A+g="}'::jsonb, 1.00),
    ('2.50'::jsonb, 2.50),
    ('null'::jsonb, null::numeric)
) as sample(encoded, expected)
where staging.cdc_decimal(encoded, 2) is distinct from expected
