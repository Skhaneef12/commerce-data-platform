"""MDM matching and survivorship scenarios."""
from __future__ import annotations

import pytest

from commerce_platform.transforms.mdm import run_mdm
from tests.conftest import ts

pytestmark = pytest.mark.spark

ERP_SCHEMA = ("customer_id long, first_name string, last_name string, email string, phone string, "
              "country_code string, segment string, updated_at timestamp")
CRM_SCHEMA = ("crm_id string, first_name string, last_name string, email string, phone string, "
              "country_code string, last_modified timestamp")


@pytest.fixture(scope="module")
def mdm(spark):
    erp = spark.createDataFrame([
        (1, "Ana", "Silva", "ana.silva1@example.com", "+1 555-123-4567", "US", "SMB", ts("2026-09-01 00:00:00")),
        (2, "Bruno", "Gomez", "bruno@example.com", "+1 555-000-1111", "UY", "ENTERPRISE", ts("2026-09-01 00:00:00")),
        (3, "Carla", "Lopez", "carla@example.com", None, "BR", "CONSUMER", ts("2026-09-01 00:00:00")),
    ], ERP_SCHEMA)
    crm = spark.createDataFrame([
        # R1: same email, different case/whitespace; newer phone
        ("CRM-1", "A.", "Silva", "  ANA.SILVA1@EXAMPLE.COM ", "(555) 999 8888", "US", ts("2026-10-01 00:00:00")),
        # R2: no email, same phone digits + same last name (different format)
        ("CRM-2", "Bruno", "GOMEZ", None, "0015550001111", "UY", ts("2026-09-15 00:00:00")),
        # transitive: shares CRM-1's new phone + last name -> joins Ana's cluster via CRM-1
        ("CRM-3", "Ana", "Silva", None, "555-999-8888", "US", ts("2026-09-20 00:00:00")),
        # CRM-only prospect
        ("CRM-9", "Zoe", "Kim", "zoe@prospect.example", None, "DE", ts("2026-10-02 00:00:00")),
        # same phone as Bruno but different last name -> must NOT match
        ("CRM-7", "Pablo", "Rivera", None, "555-000-1111", "MX", ts("2026-09-10 00:00:00")),
    ], CRM_SCHEMA)
    master, xref = run_mdm(erp, crm)
    return {r.master_customer_id: r for r in master.collect()}, \
        {(r.source_system, r.source_id): r.master_customer_id for r in xref.collect()}


def test_email_match_ignores_case_and_whitespace(mdm):
    _, xref = mdm
    assert xref[("CRM", "CRM-1")] == xref[("ERP", "1")] == "MC-E1"


def test_phone_plus_last_name_match(mdm):
    _, xref = mdm
    assert xref[("CRM", "CRM-2")] == "MC-E2"


def test_matching_is_transitive(mdm):
    _, xref = mdm
    assert xref[("CRM", "CRM-3")] == "MC-E1"


def test_phone_alone_is_not_enough(mdm):
    _, xref = mdm
    assert xref[("CRM", "CRM-7")] != "MC-E2"
    assert xref[("CRM", "CRM-7")] == "MC-CCRM-7"


def test_crm_only_record_gets_crm_based_master_id(mdm):
    master, xref = mdm
    assert xref[("CRM", "CRM-9")] == "MC-CCRM-9"
    assert master["MC-CCRM-9"].is_erp_customer is False


def test_survivorship_trusts_erp_names_and_takes_newest_contact(mdm):
    master, _ = mdm
    ana = master["MC-E1"]
    assert ana.first_name == "Ana"            # ERP beats the CRM's "A."
    assert ana.segment == "SMB"               # only the ERP has a segment
    assert ana.phone == "5559998888"          # newest non-null phone (CRM-1, Oct 1)
    assert ana.email == "ana.silva1@example.com"
    assert ana.source_record_count == 3


def test_one_golden_record_per_cluster(mdm):
    master, xref = mdm
    assert len(master) == len(set(xref.values())) == 5  # Ana, Bruno, Carla, Zoe, Pablo
