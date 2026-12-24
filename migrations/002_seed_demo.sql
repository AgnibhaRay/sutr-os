-- Demo factory: a kurta unit in Kolkata. Time is compressed: 1 factory day = 6 seconds.
INSERT INTO tenants (id, name, owner_name, owner_phone, policy) VALUES (
    '11111111-1111-1111-1111-111111111111',
    'Meena Garments, Kolkata', 'Vikram', '+91-98300-00001',
    '{
      "stages": [
        {"name": "dyeing",     "role": "dyer",        "unit": "METERS", "units_per_piece": 1.6, "rate_paise": 3800, "sla_days": 5, "tolerance_pct": 3,   "max_lots": 1},
        {"name": "stitching",  "role": "tailor",      "unit": "PIECES", "units_per_piece": 1,   "rate_paise": 7000, "sla_days": 7, "tolerance_pct": 0.5, "max_lots": 2},
        {"name": "embroidery", "role": "embroiderer", "unit": "PIECES", "units_per_piece": 1,   "rate_paise": 4500, "sla_days": 6, "tolerance_pct": 0.5, "max_lots": 2},
        {"name": "finishing",  "role": "finisher",    "unit": "PIECES", "units_per_piece": 1,   "rate_paise": 1200, "sla_days": 2, "tolerance_pct": 0,   "max_lots": 1}
      ],
      "fabric_meters_per_piece": 1.6,
      "fabric_cost_paise_per_meter": 12000,
      "auto_accept_order_limit_paise": 20000000,
      "min_margin_pct": 10,
      "auto_pay_limit_paise": 2500000,
      "confidence_floor": 0.8,
      "max_chases": 2,
      "max_ship_shortfall_pct": 3,
      "transit_days": 2,
      "day_seconds": 6
    }'::jsonb
);

INSERT INTO karigars (tenant_id, name, role, phone, capacity_per_day, rework_count, completed_lots) VALUES
    ('11111111-1111-1111-1111-111111111111', 'Maa Tara Dyeing', 'dyer',        '+91-98300-10001', 400, 1, 40),
    ('11111111-1111-1111-1111-111111111111', 'Rafiq',           'tailor',      '+91-98300-20001', 30,  0, 22),
    ('11111111-1111-1111-1111-111111111111', 'Salma',           'tailor',      '+91-98300-20002', 25,  1, 18),
    ('11111111-1111-1111-1111-111111111111', 'Bablu',           'tailor',      '+91-98300-20003', 30,  9, 12),
    ('11111111-1111-1111-1111-111111111111', 'Imran Zari Work', 'embroiderer', '+91-98300-30001', 40,  0, 15),
    ('11111111-1111-1111-1111-111111111111', 'Nasreen',         'embroiderer', '+91-98300-30002', 35,  2, 20),
    ('11111111-1111-1111-1111-111111111111', 'Sunita Finishing','finisher',    '+91-98300-40001', 150, 0, 30);

INSERT INTO fabric_stock (tenant_id, sku, name, available_meters, reorder_point_meters) VALUES
    ('11111111-1111-1111-1111-111111111111', 'cambric-ivory',  '60s Cambric Ivory',    1000.00, 250.00),
    ('11111111-1111-1111-1111-111111111111', 'cotton-printed', 'Printed Voile Cotton',  500.00, 150.00);

INSERT INTO stock_movements (tenant_id, sku, direction, meters, idempotency_key) VALUES
    ('11111111-1111-1111-1111-111111111111', 'cambric-ivory',  'INBOUND', 1000.00, 'seed:cambric-ivory'),
    ('11111111-1111-1111-1111-111111111111', 'cotton-printed', 'INBOUND',  500.00, 'seed:cotton-printed');

INSERT INTO agent_memories (tenant_id, entity_type, entity_id, entity_name, fact, fact_hash, confidence, observations) VALUES
    ('11111111-1111-1111-1111-111111111111', 'karigar', 'Bablu',         'Bablu',         'High rework history: defects reported on 9 of 12 past lots; avoid for tight-deadline orders.', 'bablu-high-rework', 0.960, 9),
    ('11111111-1111-1111-1111-111111111111', 'karigar', 'Rafiq',         'Rafiq',         'Reliable tailor: 22 completed lots with zero rework; responds quickly on WhatsApp.',           'rafiq-reliable',    0.980, 22),
    ('11111111-1111-1111-1111-111111111111', 'buyer',   'Sohan Exports', 'Sohan Exports', 'Repeat export buyer: prefers crisp delivery updates and typically settles invoices in 5 days.', 'sohan-reliable',    0.920, 4);

INSERT INTO shared_context (tenant_id, scope, key, author_agent, severity, summary, data) VALUES
    ('11111111-1111-1111-1111-111111111111', 'company',        'shift_policy',    'manager', 'INFO', 'Autonomy active: auto-accept orders <= ₹2L, auto-pay <= ₹25k, auto-procure fabric when SKU dips below reorder point.', '{"auto_procure":true}'::jsonb),
    ('11111111-1111-1111-1111-111111111111', 'karigar:Bablu',  'quality_watch',   'people',  'WARN', 'Bablu has 75% historical rework (9/12 lots); People Agent deprioritizes him automatically for export orders.', '{"rework_pct":75}'::jsonb);

INSERT INTO agent_messages (tenant_id, thread_id, from_agent, to_agent, topic, body, dedupe_key) VALUES
    ('11111111-1111-1111-1111-111111111111', 'boot-init', 'manager', 'all', 'shift_start', 'Company Manager online for Meena Garments. Shared context synced across Sales, Fabric, Purchase, People, Work-Order, Finance, Dispatch, and Accounts agents.', 'seed:boot-init');
