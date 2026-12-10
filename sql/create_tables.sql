CREATE SCHEMA IF NOT EXISTS faers_infnet;

-- ---------------------------------------------------------------------
-- atualiza updated_at somente quando a linha realmente muda 
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION faers_infnet.set_updated_at()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW IS DISTINCT FROM OLD THEN
        NEW.updated_at := now();
    END IF;
    RETURN NEW;
END;
$$;

-- ---------------------------------------------------------------------
-- Desfecho do caso (OUTC.outc_cod)
-- severity_level: ordinal, quanto MAIOR, mais grave
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS faers_infnet.dim_outcome (
    outc_cod        text        PRIMARY KEY
                                CHECK (outc_cod = upper(btrim(outc_cod)) AND outc_cod <> ''),
    description     text        NOT NULL,
    severity_level  smallint    NOT NULL CHECK (severity_level BETWEEN 1 AND 6),
    is_active       boolean     NOT NULL DEFAULT true,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);


-- ---------------------------------------------------------------------
-- Ocupação do notificador (DEMO.occp_cod)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS faers_infnet.dim_occupation (
    occp_cod        text        PRIMARY KEY
                                CHECK (occp_cod = upper(btrim(occp_cod)) AND occp_cod <> ''),
    description     text        NOT NULL,
    is_active       boolean     NOT NULL DEFAULT true,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- Papel do medicamento no caso (DRUG.role_cod)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS faers_infnet.dim_drug_role (
    role_cod        text        PRIMARY KEY
                                CHECK (role_cod = upper(btrim(role_cod)) AND role_cod <> ''),
    description     text        NOT NULL,
    is_active       boolean     NOT NULL DEFAULT true,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- Gatilhos de updated_at
-- ---------------------------------------------------------------------
CREATE OR REPLACE TRIGGER trg_dim_outcome_updated_at
    BEFORE UPDATE ON faers_infnet.dim_outcome
    FOR EACH ROW EXECUTE FUNCTION faers_infnet.set_updated_at();

CREATE OR REPLACE TRIGGER trg_dim_occupation_updated_at
    BEFORE UPDATE ON faers_infnet.dim_occupation
    FOR EACH ROW EXECUTE FUNCTION faers_infnet.set_updated_at();

CREATE OR REPLACE TRIGGER trg_dim_drug_role_updated_at
    BEFORE UPDATE ON faers_infnet.dim_drug_role
    FOR EACH ROW EXECUTE FUNCTION faers_infnet.set_updated_at();