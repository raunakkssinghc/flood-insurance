# Florida, 2023

The [claims](https://www.fema.gov/about/reports-and-data/openfema/v3/NfipClaimsV3.parquet) and [policies](https://www.fema.gov/about/reports-and-data/openfema/v3/NfipPoliciesV3.parquet) files are public OpenFEMA snapshots. Amounts are nominal dollars as reported in the release.

| Source | Last modified (UTC) | Bytes | ETag |
| --- | --- | ---: | --- |
| Claims v3 | 2026-11-16 | 107977813 | baa19818ed64cdf2034fb7ae0c441876:1794871797.223441 |
| Policies v3 | 2026-11-17 | 2520476830 | a22b51f282bc073ab0ee0a76362b19f8:1794913248.194463 |

## Losses

There are 10,300 Florida claim records with a 2023 loss date and 10,300 distinct record IDs. The OpenFEMA API returned the same row count for the filter. Only one row lacks a county code. The gross building-payment field has 448 missing values and 1,465 explicit zeros. Thirteen records report a positive building, contents or ICC payment recovery.

Use the three net payment fields for the payout mart: building, contents and increased cost of compliance. All three are populated throughout this slice. Sum the components once and group by state and loss month. A later payment or recovery can change an earlier loss month's total. This extract cannot reconstruct the cash disbursed each month.

## Policies in force

The policy extract includes 2,198,643 distinct term records with effective date before 2024 and termination after January 1, 2023. Of those, 1,085,486 started before 2023. All have valid coverage and unit counts in this slice. FEMA defines termination as the effective end of coverage, including cancellation. For each month-end use `effective_date <= month_end AND termination_date > month_end`.

Keep both active contract rows and the sum of `policyCount`. A condominium association contract can cover multiple units. At December 31, 1,115,731 active rows represent 1,752,488 policies in force. Sum building and contents coverage directly from the active contracts. Multiplying those amounts by unit count would count a contract's total coverage repeatedly.

Read the [FEMA counting guidance](https://agents.floodsmart.gov/flood-maps-and-data/faqs-about-nfip-data) and [v3 policy field definitions](https://www.fema.gov/api/open/v1/DataSetFields?%24filter=openFemaDataSet%20eq%20%27NfipPolicies%27%20and%20datasetVersion%20eq%203).

## Replay and revisions

The Databricks check used 200 real claim records and the same source file twice. Both passes matched the input exactly; the second merge inserted and updated zero rows. The bulk files establish uniqueness within this release. Before using record ID as a cross-release merge key, compare a second release and account for changed, disappeared and reassigned IDs.
