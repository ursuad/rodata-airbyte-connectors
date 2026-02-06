"""Constants for the rodata package."""

# CKAN API
CKAN_BASE_URL = "https://data.gov.ro"
CKAN_API_VERSION = "3"

# Known dataset IDs (discovered from data.gov.ro)
DATASET_IDS = {
    # SEAP Public Procurement by year
    "seap_2025": "e0cf7ffc-1fa0-4ffb-a82f-c83981d81f21",
    "seap_2024": "ea23b8e0-9c3a-4c45-a1b2-placeholder2024",  # TODO: Discover via catalog
    "seap_2023": "07234a4a-8315-4ad5-b761-813a9671a851",
    # ONRC Company Registry
    "onrc_companies": "af23b03b-2b08-4f07-90bf-414c007e1e86",  # Most recent (Aug 2025)
    "onrc_companies_alt": "8d8df42c-830a-425e-8d5e-ed975b9073ac",  # Legacy ID
    # ANCPI Property Sales
    "ancpi_property_sales_2020": "8547f1d6-9d8d-43f5-8c81-b98daf389fed",
    # EU Fund Payments
    "poca_payments_2018": "6668e403-d8fc-47f3-b4ba-40576c96e949",
    "podca_payments": "44d45950-c13a-4340-9823-c69aaa09b83c",
    # Budget Execution
    "budget_health": "cec40390-0113-470f-a182-5f192e66e10a",
}

# Resource patterns for SEAP dataset
# Note: Quarters are named T1, TII, TIII, T IV (mix of Arabic and Roman numerals)
SEAP_RESOURCE_PATTERNS = {
    "direct_purchases": r"Achizi.*directe.*T\s*(1|I{1,3}|IV).*2025",
    "contracts": r"Contracte.*T\s*(1|I{1,3}|IV).*2025",
    "award_notices": r"Notific.*atribuire.*T\s*(1|I{1,3}|IV).*2025",
}

# ONRC resource names
ONRC_RESOURCES = {
    "companies": "OD_FIRME.CSV",
    "legal_reps": "OD_REPREZENTANTI_LEGALI.CSV",
    "company_status": "OD_STARE_FIRMA.CSV",
}

# Table names
TABLE_NAMES = {
    "seap_direct_purchases": "seap_direct_purchases",
    "seap_awarded_contracts": "seap_awarded_contracts",
    "onrc_companies": "onrc_companies",
    "onrc_legal_reps": "onrc_legal_reps",
}

# Lead table names
LEAD_TABLES = {
    "top_suppliers": "leads_top_suppliers_per_buyer",
    "repeat_purchases": "leads_repeat_direct_purchases",
    "shared_reps": "leads_shared_legal_reps",
}

# SQLite index definitions
SQLITE_INDEXES = {
    "seap_direct_purchases": [
        ("idx_sdp_buyer_cui", "buyer_cui"),
        ("idx_sdp_supplier_cui", "supplier_cui"),
        ("idx_sdp_purchase_date", "purchase_date"),
        ("idx_sdp_source_period", "source_period"),
    ],
    "seap_awarded_contracts": [
        ("idx_sac_buyer_cui", "buyer_cui"),
        ("idx_sac_supplier_cui", "supplier_cui"),
        ("idx_sac_award_date", "award_date"),
    ],
    "onrc_companies": [
        ("idx_oc_cui", "cui"),
        ("idx_oc_company_name", "company_name"),
    ],
    "onrc_legal_reps": [
        ("idx_olr_registration_number", "registration_number"),
        ("idx_olr_rep_name", "rep_name"),
    ],
}

# Default thresholds for lead generation
DEFAULT_REPEAT_PURCHASE_THRESHOLD = 5
