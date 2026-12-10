-- ---------------------------------------------------------------------
-- Carga inicial (ON CONFLICT DO NOTHING = reexecução não altera nada)
-- ---------------------------------------------------------------------

-- Ordem de gravidade definida para projeto (o FDA não define ranking entre
-- desfechos): DE > LT > DS = CA > HO > RI > OT.
INSERT INTO faers_infnet.dim_outcome (outc_cod, description, severity_level) VALUES
    ('DE', 'Death',                                                        6),
    ('LT', 'Life-Threatening',                                             5),
    ('DS', 'Disability',                                                   4),
    ('CA', 'Congenital Anomaly',                                           4),
    ('HO', 'Hospitalization - Initial or Prolonged',                       3),
    ('RI', 'Required Intervention to Prevent Permanent Impairment/Damage', 2),
    ('OT', 'Other Serious (Important Medical Event)',                      1)
ON CONFLICT (outc_cod) DO NOTHING;

INSERT INTO faers_infnet.dim_occupation (occp_cod, description) VALUES
    ('MD', 'Physician'),
    ('PH', 'Pharmacist'),
    ('OT', 'Other health-professional'),
    ('LW', 'Lawyer'),
    ('CN', 'Consumer')
ON CONFLICT (occp_cod) DO NOTHING;

INSERT INTO faers_infnet.dim_drug_role (role_cod, description) VALUES
    ('PS', 'Primary Suspect Drug'),
    ('SS', 'Secondary Suspect Drug'),
    ('C',  'Concomitant'),
    ('I',  'Interacting'),
    ('DN', 'Drug Not Administered')
ON CONFLICT (role_cod) DO NOTHING;