from dataclasses import asdict, replace
from io import BytesIO

import pandas as pd
import pytest
from givingtuesday_datamart.client import BasicFieldsRow, NonprofitHit, GrantSummary, FunderIdentity
from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import _assemble_cb_shape


def test_structured_granters_and_names_survive_assembly_and_parquet():
    hit = NonprofitHit('012345678', 'Legal', 'Second', 'City', 'CA', 1, 'Mission', dba_name='Trading')
    basic = [BasicFieldsRow('012345678', 'Legal', 'Second', year, None, None, 'City', 'CA', '12345',
                            'example.org', 1000, 500, gov, 500 - (gov or 0), dba_name='Trading')
             for year, gov in [(2023, 100), (2024, None)]]
    granters = [FunderIdentity('111111111', 'Shared', None, None), FunderIdentity('222222222', 'Shared', 'Line 2', 'DBA')]
    summaries = [GrantSummary('012345678', year, 250, 3, granters) for year in [2023, 2024]]
    result = _assemble_cb_shape([hit], pd.DataFrame([asdict(r) for r in basic]),
                                pd.DataFrame([asdict(r) for r in summaries]), 'total_cash_contributions')
    row = result.iloc[0]
    assert [row[k] for k in ['businessname1', 'businessname2', 'dba_name']] == ['Legal', 'Second', 'Trading']
    assert row['granters'] == [asdict(g) for g in granters]
    assert row['total_grants_amount'] == 500
    assert 'Funders' not in result and 'Funder_Names' not in result
    # Government grants pivot next to the funding years; a blank line is 0.
    assert [row[k] for k in ['Funding_2023', 'Funding_2024']] == [500, 500]
    assert [row[k] for k in ['government_grants_2023', 'government_grants_2024']] == [100, 0]
    assert row['total_government_grants'] == 100
    buffer = BytesIO()
    result.to_parquet(buffer)
    buffer.seek(0)
    loaded = pd.read_parquet(buffer).iloc[0]['granters'].tolist()
    assert loaded == row['granters']
    empty = _assemble_cb_shape([hit], pd.DataFrame([asdict(r) for r in basic]), pd.DataFrame(), 'total_cash_contributions')
    assert empty.iloc[0]['granters'] == []


def test_assembly_completes_the_name_and_cleans_the_dba():
    basic = [BasicFieldsRow('012345678', 'HARLOW YOUTH CLUBS OF', 'EASTERN COUNTY INC', 2024, None, None, 'City', 'CA',
                            '12345', 'example.org', 1000, 500, 100, 400, dba_name='DBA BRIGHT PATH')]
    hit = NonprofitHit('012345678', 'HARLOW YOUTH CLUBS OF', 'EASTERN COUNTY INC', 'City', 'CA', 1, 'Mission',
                       dba_name='DBA BRIGHT PATH')
    row = _assemble_cb_shape([hit], pd.DataFrame([asdict(r) for r in basic]), pd.DataFrame(),
                             'total_cash_contributions').iloc[0]
    assert row['Organization'] == 'HARLOW YOUTH CLUBS OF EASTERN COUNTY INC'
    assert row['DBA'] == 'BRIGHT PATH'
    assert [row[k] for k in ['businessname1', 'businessname2', 'dba_name']] == [
        'HARLOW YOUTH CLUBS OF', 'EASTERN COUNTY INC', 'DBA BRIGHT PATH']


def test_summary_callback_reuses_query_and_excludes_removed_recipients():
    from unittest.mock import Mock
    from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import query_process_givingtuesday_data

    client = Mock()
    eins = ['012345678', '111111111', '333333333']
    client.search_nonprofits.return_value = [
        NonprofitHit(ein, 'Legal', None, 'City', 'CA', 1, 'Mission') for ein in eins]
    # The third search hit has no basic fields and will not be returned.
    client.get_basic_fields.return_value = [
        BasicFieldsRow(ein, 'Legal', None, 2024, None, None, 'City', 'CA', '12345',
                       'example.org', 1000, 500, 100, 400) for ein in eins[:2]]
    donor = FunderIdentity('111111111', 'Donor', 'Second', None)
    summaries = [GrantSummary(ein, year, 250, 3, [donor])
                 for ein in eins for year in [2023, 2024]]
    client.get_grant_summaries.return_value = summaries
    callback = Mock()
    result = query_process_givingtuesday_data(
        search_terms_list=['education'], client=client, on_grant_summaries=callback)
    client.get_grant_summaries.assert_called_once()
    callback.assert_called_once_with(summaries[:2])
    assert result['ein'].tolist() == ['01-2345678']
    assert result.iloc[0]['total_grants_amount'] == 500


def test_empty_search_calls_summary_callback_without_query():
    from unittest.mock import Mock
    from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import query_process_givingtuesday_data

    client = Mock()
    client.search_nonprofits.return_value = []
    callback = Mock()
    result = query_process_givingtuesday_data(
        search_terms_list=['education'], client=client, on_grant_summaries=callback)
    callback.assert_called_once_with([])
    client.get_grant_summaries.assert_not_called()
    assert result.empty


def _granter_rule_client():
    """Three search hits: an operator and a regranter that each gave to the third, a plain grantee."""
    from unittest.mock import Mock

    def years(ein, name, grants_paid, expenses):
        return [BasicFieldsRow(ein, name, None, year, None, None, 'City', 'CA', '12345', 'example.org',
                               1000, 500, None, 500, grants_to_domestic_orgs=paid, total_functional_expenses=expenses)
                for year, paid in zip([2023, 2024], grants_paid)]

    client = Mock()
    client.search_nonprofits.return_value = [
        NonprofitHit(ein, name, None, 'City', 'CA', 1, 'Mission')
        for ein, name in [('111111111', 'Operator'), ('222222222', 'Regranter'), ('333333333', 'Grantee')]]
    # The operator made one grant in two years (a blank line 1 is zero): 100 of 2000 is 5%.
    # The regranter pays out 600 of 2000: 30%, exactly on the threshold.
    client.get_basic_fields.return_value = (
        years('111111111', 'Operator', [100, None], 1000)
        + years('222222222', 'Regranter', [400, 200], 1000)
        + years('333333333', 'Grantee', [None, None], 1000))
    givers = [FunderIdentity('111111111', 'Operator', None, None), FunderIdentity('222222222', 'Regranter', None, None)]
    client.get_grant_summaries.return_value = [GrantSummary('333333333', 2024, 250, 2, givers)]
    return client


needs_grants_paid = pytest.mark.skipif(
    'grants_to_domestic_orgs' not in BasicFieldsRow.__dataclass_fields__,
    reason='needs givingtuesday-datamart 0.2.2 (grants paid and functional expenses on BasicFieldsRow)')


@needs_grants_paid
def test_granter_rule_keeps_an_operator_that_made_one_grant():
    from unittest.mock import Mock
    from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import query_process_givingtuesday_data

    removed = Mock()
    result = query_process_givingtuesday_data(
        search_terms_list=['education'], client=_granter_rule_client(),
        granter_min_grant_share=0.30, on_granters_removed=removed).set_index('Organization')
    assert sorted(result.index) == ['Grantee', 'Operator']
    operator = result.loc['Operator']
    assert (operator['grants_paid_to_orgs'], operator['functional_expenses']) == (100, 2000)
    assert operator['grants_paid_share'] == 0.05
    assert operator['n_grantees_in_search'] == 1 and result.loc['Grantee', 'n_grantees_in_search'] == 0
    # The single-year inputs are not left beside the pooled figures.
    assert 'grants_to_domestic_orgs' not in result and 'total_functional_expenses' not in result
    removed.assert_called_once()
    dropped = removed.call_args.args[0]
    assert dropped.to_dict('records') == [dict(
        ein='22-2222222', id='givingtuesday_22-2222222', Organization='Regranter',
        grants_paid_to_orgs=600, functional_expenses=2000, grants_paid_share=0.3, n_grantees_in_search=1)]


@needs_grants_paid
def test_zero_share_removes_every_granter_none_removes_no_one_and_forced_eins_are_spared():
    from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import query_process_givingtuesday_data

    client = _granter_rule_client()
    # The default, 0, is what remove_granter_eins=True did.
    assert query_process_givingtuesday_data(
        search_terms_list=['education'], client=client)['Organization'].tolist() == ['Grantee']
    # None is what remove_granter_eins=False did.
    everyone = query_process_givingtuesday_data(
        search_terms_list=['education'], client=client, granter_min_grant_share=None)
    assert sorted(everyone['Organization']) == ['Grantee', 'Operator', 'Regranter']
    client.get_nonprofits_by_ein.return_value = [NonprofitHit('222222222', 'Regranter', None, 'City', 'CA', 1, 'Mission')]
    forced = query_process_givingtuesday_data(
        search_terms_list=['education'], client=client, granter_min_grant_share=0.30,
        force_include_eins=['222222222'])
    assert sorted(forced['Organization']) == ['Grantee', 'Operator', 'Regranter']


@needs_grants_paid
def test_granter_without_expenses_is_kept_by_a_share_and_removed_at_zero():
    from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import query_process_givingtuesday_data

    client = _granter_rule_client()
    client.get_basic_fields.return_value = [
        replace(row, total_functional_expenses=0) if row.ein == '222222222' else row
        for row in client.get_basic_fields.return_value]
    result = query_process_givingtuesday_data(
        search_terms_list=['education'], client=client, granter_min_grant_share=0.30).set_index('Organization')
    assert pd.isna(result.loc['Regranter', 'grants_paid_share'])
    # Zero removes every granter without looking at a share.
    assert 'Regranter' not in query_process_givingtuesday_data(
        search_terms_list=['education'], client=client)['Organization'].tolist()


def test_min_grant_share_needs_a_client_that_reports_grants_paid():
    from unittest.mock import Mock, patch
    from vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday import (
        _grant_share_by_ein, query_process_givingtuesday_data)

    older = pd.DataFrame({'ein': ['111111111'], 'taxyear': [2024]})
    assert _grant_share_by_ein(older) is None
    assert _grant_share_by_ein(pd.DataFrame()).empty
    # A client from before 0.2.2 returns rows without the two columns.
    client = Mock()
    client.search_nonprofits.return_value = [NonprofitHit('111111111', 'Legal', None, 'City', 'CA', 1, 'Mission')]
    client.get_grant_summaries.return_value = []
    module = 'vdl_tools.scrape_enrich.givingtuesday.query_prepare_givingtuesday'
    with patch(f'{module}._records_to_df', return_value=older):
        with pytest.raises(ValueError, match='0.2.2'):
            query_process_givingtuesday_data(
                search_terms_list=['education'], client=client, granter_min_grant_share=0.30)
