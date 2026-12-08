-- Decode Kafka Connect Decimal bytes or Debezium VariableScaleDecimal.
CREATE FUNCTION staging.cdc_decimal(encoded jsonb, column_scale integer)
RETURNS numeric
LANGUAGE plpgsql
IMMUTABLE STRICT PARALLEL SAFE
AS $$
DECLARE
    value_bytes bytea;
    scale integer := column_scale;
    unscaled numeric := 0;
    byte_index integer;
BEGIN
    CASE jsonb_typeof(encoded)
        WHEN 'null' THEN RETURN NULL;
        WHEN 'number' THEN RETURN (encoded #>> '{}')::numeric;
        WHEN 'string' THEN value_bytes := decode(encoded #>> '{}', 'base64');
        WHEN 'object' THEN
            scale := (encoded ->> 'scale')::integer;
            value_bytes := decode(encoded ->> 'value', 'base64');
        ELSE RAISE EXCEPTION 'Unsupported CDC decimal encoding';
    END CASE;
    IF scale NOT BETWEEN 0 AND 14 OR scale IS NULL OR
       coalesce(octet_length(value_bytes), 0) NOT BETWEEN 1 AND 16 THEN
        RAISE EXCEPTION 'Invalid CDC decimal representation';
    END IF;
    IF get_byte(value_bytes, 0) >= 128 THEN
        unscaled := -1;
    END IF;
    FOR byte_index IN 0..octet_length(value_bytes) - 1 LOOP
        unscaled := unscaled * 256 + get_byte(value_bytes, byte_index);
    END LOOP;
    RETURN unscaled / power(10::numeric, scale);
END;
$$;
