-- Only remove the retired CLI and its paired model. Keep Antigravity's Gemini models.
UPDATE teams SET efficiency_settings = json_remove(efficiency_settings,
    '$.fallback_lead_backend', '$.fallback_lead_model')
WHERE CASE WHEN json_valid(efficiency_settings)
    THEN lower(trim(json_extract(efficiency_settings, '$.fallback_lead_backend'))) = 'gemini'
    ELSE 0 END;
