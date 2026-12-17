#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Wed Jul 28 13:13:00 2021

@author: ericberlow
"""

import pandas as pd
from vdl_tools.shared_tools import common_functions as cf
from vdl_tools.linkedin.utils.linkedin_url import extract_linkedin_id
import vdl_tools.shared_tools.cb_funding_calculations as fcalc
import vdl_tools.shared_tools.cb_funding_types as ft
from vdl_tools.shared_tools.tools.falsey_checks import coerced_bool
from vdl_tools.shared_tools.tools.logger import logger


def combine_cb_cd(
    df_cb,  # processed crunchbase data
    df_cd,  # processed candid data
    out_name,  # json filename to write combined results
    funding_type_map_path=None,  # DEPRECATED, ignored: funding types now map in code (cb_funding_types.py)
):
    """Stack the processed Crunchbase and Candid frames, normalize org type,
    fill the raw funding columns for rows that only carry display values, and
    add Stage_Category / Philanthropy_vs_Venture. Writes the combined json.

    Funding-type display names are assigned upstream (prepare_crunchbase for
    Crunchbase rows; the Candid prep writes 'Grant' / 'Philanthropy' directly),
    so nothing is re-mapped here.
    """
    ##########################################
    # COMBINE CRUNCHBASE WITH CANDID AND WRITE CLEANED FILE

    if funding_type_map_path is not None:
        logger.warning("combine_cb_cd: funding_type_map_path is ignored; the funding-type "
                       "mapping lives in vdl_tools.shared_tools.cb_funding_types")

    print("\nCOMBINING CRUNCHBASE and CANDID")
    df_cb_cd = pd.concat([df_cb, df_cd], ignore_index=True)

    org_type_map = {
        'for_profit': 'For Profit',
        'non_profit': 'Non Profit',
        'Nonprofit': 'Non Profit',
        'Non-profit': 'Non Profit',
        'no data': 'No Data'
    }

    cf.add_nodata(df_cb_cd, ['Org Type'])
    df_cb_cd['Org Type'] = df_cb_cd['Org Type'].apply(lambda x: org_type_map[x] if x in org_type_map else x)

    # Funding Types is always a list (Candid rows may carry a bare string)
    df_cb_cd['Funding Types'] = df_cb_cd['Funding Types'].apply(
        lambda x: x if isinstance(x, list) else ([] if x is None or x == '' or x != x else [x])
    )

    # Rows from sources without raw funding columns (Candid) get them derived
    # from their display values, so every row has both vocabularies.
    for raw_col, display_col in [(ft.FUNDING_TYPES_RAW_COL, 'Funding Types'),
                                 (ft.FUNDING_STAGE_RAW_COL, 'Funding Stage')]:
        if raw_col not in df_cb_cd.columns:
            df_cb_cd[raw_col] = None
        missing = df_cb_cd[raw_col].isna()
        df_cb_cd.loc[missing, raw_col] = df_cb_cd.loc[missing, display_col].apply(ft.as_raw)

    df_cb_cd['Stage_Category'] = df_cb_cd['Funding Stage']  # same as Funding Stage; kept for downstream readers
    df_cb_cd['Stage_Category'].fillna('', inplace=True)
    # add philanthropy versus venture
    df_cb_cd['Philanthropy_vs_Venture'] = df_cb_cd.apply(lambda x: fcalc.p_vs_venture(company_row=x), axis=1)

    # TODO: dedupe by aggregating that are in both datasets
    df_cb_cd = df_cb_cd.drop_duplicates(subset=['id', 'Data Source'])

    df_cb_cd.to_json(out_name, orient='records')
    return df_cb_cd


def combine_cb_cd_li(
    df_cb_cd,
    df_li_orgs_scraped,
    linkedin_url_column='LinkedIn',
    original_website_column='Website_cb_cd',
    website_column='Website',
    linkedin_website_column='Website LinkedIn',
    hq_address_column='hq_address',
):
    #####################################################################
    # COMBINE LINKEDIN RESULTS WITH CRUNCHBASE AND CANDID METADATA
    # df_cb_cd = processed and combined raw crunchbase and candid data
    # df_li_orgs_scraped = processed and cleaned linked in scraping results


    li_cb_size_map = {"51-100": "51-500", # CB category
               "101-250": "51-500", # CB category
               "251-500": "51-500", # CB category
               "51-200": "51-500", # LI category
               "201-500":"51-500",  # LI category
               "0-1": "1-10", # LI category
               "2-10": "1-10", # LI category
               "1 employee": "1-10", # LI category
               }

    print("\nADDING LINKEDIN METADATA")

    # Coresignal's LinkedIn `website` field: named as LinkedIn's so it can't be read as the org's
    # source website. A new frame, so the caller's is left as it was.
    df_li_orgs_scraped = df_li_orgs_scraped.rename(columns={'website': linkedin_website_column})

    # We can merge on this because when using Coresignal bulk we can't map the EXACT
    # original linkedin url to the retrieved linkedin url and so when there are differences
    # in `http` vs `https` or trailing `/` we miss the merges
    # This is a workaround to merge on the extracted linkedin id
    df_cb_cd['extracted_linkedin_id'] = df_cb_cd[linkedin_url_column].apply(
        lambda x: extract_linkedin_id(x)
        if coerced_bool(x) else None
    )
    df_li_orgs_scraped['extracted_linkedin_id'] = df_li_orgs_scraped['original_id'].apply(
        lambda x: extract_linkedin_id(x)
        if coerced_bool(x) else None
    )

    # add linkedin to original metadata
    df_cb_cd_li = df_cb_cd.copy()
    if df_li_orgs_scraped is not None:
        # add 'success' flag to scraped results
        df_li_orgs_scraped['li_scrape'] = "successfully scraped"
        # merge with cb cd
        df_cb_cd_li = df_cb_cd.merge(
            df_li_orgs_scraped,
            left_on="extracted_linkedin_id",
            right_on='extracted_linkedin_id',
            how='left',
            suffixes=("_cb_cd", "_li")
        )
    else:
        print('LinkedIn data is empty, skipping...')

    # COMBINE CB, CD, and LI metadata for Enrichment
    # combine HQ locations (fill empty LI locations with CB/CD hq)
    if 'Location' not in df_cb_cd_li:
        df_cb_cd_li['Location'] = None

    def _fill_hq_location(row):
        if coerced_bool(row['hq_location']):
            return row['hq_location']
        else:
            return row[hq_address_column]

    df_cb_cd_li['Location'] = df_cb_cd_li.apply(_fill_hq_location, axis=1)


    def _ensure_list(val):
        """Ensure val returns as a list

        We need this because some values from Candid come as `|` and some
        from Crunchbase come as lists. We need to ensure that all values
        are lists for consistency.

        REMOVE ME ONCE WE FINALIZED ALL DATA TO JSON
        """
        if not coerced_bool(val):
            return []

        if isinstance(val, list):
            return val
        else:
            return cf.split(delimiters=["|"], string=val)

    # # Rename and clean rare sector tags
    df_cb_cd_li['Sector'] = df_cb_cd_li['sectors_cb_cd'].apply(_ensure_list)
    df_cb_cd_li['Sector'] = df_cb_cd_li['Sector'].apply(lambda x: [tag.lower() for tag in x if tag] if x else [])
    # add linkedin specialties to sector tags
    df_cb_cd_li['specialties'] = df_cb_cd_li['specialties'].apply(_ensure_list)
    df_cb_cd_li['specialties'] = df_cb_cd_li['specialties'].apply(lambda x: [tag.lower() for tag in x if tag] if x else [])
    df_cb_cd_li['Sector'] = df_cb_cd_li.apply(
        lambda x: list(set(x['Sector'] + x['specialties'])),
        axis=1
    )

    print("Removing rare sector tags")
    df_cb_cd_li['Sector'], _ntags = cf.keep_tags_w_min_count_list(df_cb_cd_li, 'Sector', min_count=2)

    # combine li industry and cb/cd industry tags
    df_cb_cd_li.rename(columns={'industry': 'industry_li'}, inplace=True)

    # Ensure all industry tags are lists
    df_cb_cd_li['industries_cb_cd'] = df_cb_cd_li['industries_cb_cd'].apply(_ensure_list)
    df_cb_cd_li['industry_li'] = df_cb_cd_li['industry_li'].apply(_ensure_list)

    df_cb_cd_li['Industry'] = df_cb_cd_li.apply(
        lambda x: list(set(x['industries_cb_cd'] + x['industry_li'])),
        axis=1
    )
    df_cb_cd_li['Industry'] = df_cb_cd_li['Industry'].apply(lambda x: [tag.lower() for tag in x if tag] if x else [])

    # fill missing 'name' with Org
    df_cb_cd_li['profile_name'] = df_cb_cd_li['profile_name'].fillna(df_cb_cd_li['Organization'])

    # clean li company size for combining
    df_cb_cd_li['company_size'].fillna("", inplace=True)
    df_cb_cd_li['company_size'] = df_cb_cd_li['company_size'].str.replace(" employees", "", regex=True).str.replace(",", "", regex=True)
    # fill missing LI size with CB / CD data - assumption is that LI is the most accurate.
    df_cb_cd_li['company_size'] = df_cb_cd_li.apply(lambda x: x['n_Employees'] if x['company_size']=='' else x['company_size'], axis=1)
    # map different size categories onto common scale
    df_cb_cd_li['company_size'] = cf.find_replace_multi_from_dict_col(df_cb_cd_li, 'company_size', li_cb_size_map)
    df_cb_cd_li['company_size'].fillna('', inplace=True)
    df_cb_cd_li['company_size'] = df_cb_cd_li['company_size'].apply(lambda x: "no data" if x == '' else x)

    # fill missing  LI logo image with candid  or crunchbase logo image url
    df_cb_cd_li['image_url'] = df_cb_cd_li['image'].fillna(df_cb_cd_li['logo'])
    df_cb_cd_li.drop(['image'], axis=1, inplace=True)

    # The org's link is its source URL, with LinkedIn's site only where that is blank: the same
    # rule get_website_summaries uses. Pipelines that summarize websites (CFT, LFT) have already
    # set `website_column` that way, and the website summary and extracted_website_key come from
    # it, so it is only filled where blank, never replaced: replacing it with LinkedIn's site left
    # the link and the summary on different sites. LinkedIn's site is kept as its own column.
    if website_column not in df_cb_cd_li:
        df_cb_cd_li[website_column] = df_cb_cd_li.get(original_website_column)
    if linkedin_website_column in df_cb_cd_li:
        blank = ~df_cb_cd_li[website_column].map(coerced_bool)
        df_cb_cd_li.loc[blank, website_column] = df_cb_cd_li.loc[blank, linkedin_website_column]

    # # clean all tag columns of empty's and dupes
    # # TODO: remove this once we finalize all data to JSON and do it in prepare_crunchbase and prepare_candid
    tagCols = [
        'Investors',
        'Donors',
        'Funding Types',
        'Founders',
        'Executives',
        'Board',
        'Sector',
    ]
    for col in tagCols:
        if col not in df_cb_cd_li.columns:
            continue
        df_cb_cd_li[col] = df_cb_cd_li[col].apply(_ensure_list)
        df_cb_cd_li[col] = df_cb_cd_li[col].apply(lambda x: list(set([tag for tag in x if tag] if x else [])))

    return df_cb_cd_li
