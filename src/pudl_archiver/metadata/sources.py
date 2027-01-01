"""Metadata and operational constants."""

import datetime
from typing import Any

import pandas as pd

from pudl_archiver.metadata.constants import CONTRIBUTORS, KEYWORDS, LICENSES
from pudl_archiver.metadata.nrelcambium import nrel_cambium_generator

# To add a new contributor, follow the following format to add an entry to the
# ADDL_CONTRIBUTORS dictionary below formatted like this:
#     "name-shorthand": {
#         "title": "Catalyst Cooperative",
#         "email": "pudl@catalyst.coop",
#         "path": "https://catalyst.coop",
#         "role": "publisher",
#         "zenodo_role": "distributor",
#         "organization": "Catalyst Cooperative",
#         "orcid": "0000-1234-5678-9101"
#     }
# Note that the only required fields are title (your name) and path
# (e.g., a link to your Github account, your ORCID site or a personal webpage), but
# filling other fields is strongly encouraged!
ADDL_CONTRIBUTORS: dict[str, dict[str, Any]] = {
    "noah-parsons": {
        "name": "noah-parsons",
        "title": "Noah Parsons",
        "path": "https://github.com/Noah-Parsons",
        "roles": ["contributor"],
        "zenodo_role": "datacollector",
        "orcid": "0009-0000-7224-6040",
    },
}


NON_PUDL_SOURCES: dict[str, Any] = {
    "blscpi": {
        "title": "BLS CPI -- Bureau of Labor Statistics CPI for All Urban Consumers (CPI-U)",
        "path": "https://www.bls.gov/news.release/cpi.toc.htm",
        "description": (
            """
            The Consumer Price Index (CPI) is a metric produced by the Bureau of Labor Statistics (BLS) which measures the change in prices
            paid by consumers for goods and services. Within that, the CPI-U captures the spending patterns of an urban consumer group,
            which represents over 90 percent of the total U.S. population. It is based on the expenditures
            of almost all residents of urban or metropolitan areas, including professionals, the self-employed, the poor, the
            unemployed, and retired people, as well as urban wage earners and clerical workers.
            """
        ),
        "working_partitions": {
            "years": range(1990, datetime.datetime.now(datetime.UTC).year)
        },
        "keywords": sorted(
            {
                "cpi",
                "price",
                "inflation",
                "consumer",
                "energy price",
                "energy burden",
                "bls",
                "bureau of labor statistics",
                "consumer price index",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "cpi_info@bls.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "doelead": {
        "title": "DOE LEAD -- Low Income Energy Affordability Data",
        "path": "https://www.energy.gov/scep/low-income-energy-affordability-data-lead-tool",
        "description": (
            "This archive includes the data behind the Department of Energy's (DOE) "
            "Low Income Energy Affordability Data (LEAD) tool. The LEAD tool is an "
            "online, interactive platform that helps users make data-driven decisions "
            "on energy goals and program planning by improving their understanding of "
            "low-income and moderate-income household energy characteristics. The LEAD "
            "Tool offers the ability to select and combine geographic areas (state, "
            "county, city and census tract) into one customized group so users can see "
            "the total area for their customized geographies (e.g., specific service "
            "territories)."
        ),
        "working_partitions": {"years": [2018, 2022]},
        "keywords": sorted(
            {"doe", "lead", "low income", "energy affordability", "energy burden"}
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "LEAD.Tool@hq.doe.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eiacbecs": {
        "title": "EIA CBECS -- Commercial Buildings Energy Consumption Survey",
        "path": "https://www.eia.gov/consumption/commercial/",
        "description": (
            "The Commercial Buildings Energy Consumption Survey (CBECS) is a national "
            "sample survey that collects information on the stock of U.S. commercial "
            "buildings, including their energy-related building characteristics and "
            "energy usage data (consumption and expenditures). Commercial buildings "
            "include all buildings in which at least half of the floorspace is used for "
            "a purpose that is not residential, industrial, or agricultural. By this "
            "definition, CBECS includes building types that might not traditionally be "
            "considered commercial, such as schools, hospitals, correctional "
            "institutions, and buildings used for religious worship, in addition to "
            "traditional commercial buildings such as stores, restaurants, warehouses, "
            "and office buildings."
        ),
        "working_partitions": {
            "years": [
                2003,
                2012,
                2018,
            ]  # there are PDF only versions for 1999, 1995 and 1992
        },
        "keywords": sorted(
            {"eia", "energy", "cbecs", "consumption", "buildings", "commercial"}
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eiabluesky": {
        "title": "EIA Project BlueSky",
        "path": "https://github.com/EIAgov/BlueSky",
        "description": (
            """
            Project BlueSky is a new EIA initiative to develop a next generation energy systems model, which will
            eventually be used to produce the Annual Energy Outlook (AEO) and International Energy Outlook (IEO).
            The new model will be designed to address the complexity and interconnectivity of the modern world and
            the uncertainty associated with markets, technologies, and international trade.\n\n
            In April 2025, EIA released version 1.1 of the Project BlueSky prototype model on Github and paused
            future model development activity.
            """
        ),
        "working_partitions": {"releases": ["v1.0", "v1.1"]},
        "keywords": sorted({"eia", "nems", "aeo"}),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "EIA-NEMS-GITHUB@eia.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eianems": {
        "title": "EIA NEMS -- National Energy Modeling System",
        "path": "https://github.com/EIAgov/NEMS",
        "description": (
            "The National Energy Modeling System (NEMS) is a long-term energy-economy "
            "modeling system of U.S. energy markets. The model is used to project "
            "production, imports, exports, conversion, consumption, and prices of "
            "energy, subject to user-defined assumptions. The assumptions encompass "
            "macroeconomic and financial factors, world energy markets, resource "
            "availability and costs, behavioral and technological choice criteria, "
            "technology characteristics, and demographics. EIA's Office of Energy "
            "Analysis develops and maintains NEMS to support the Annual Energy Outlook "
            "(AEO). The NEMS model was open sourced in 2024 for the 2023 version of "
            "AEO. Beyond the model itself, the inputs for NEMS contains valuable data."
        ),
        "working_partitions": {"years": [2023]},
        "keywords": sorted({"eia", "nems", "aeo"}),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "EIA-NEMS-GITHUB@eia.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eiamecs": {
        "title": "EIA MECS -- Manufacturing Energy Consumption Survey",
        "path": "https://www.eia.gov/consumption/manufacturing/data/2018/",
        "description": (
            "EIA Form 846 A and B is more commonly known as the Manufacturing Energy "
            "Consumption Survey (MECS). MECS is a national sample survey that collects "
            "information on the stock of U.S. manufacturing establishment, their "
            "energy-related building characteristics, and their energy consumption "
            "and expenditures. MECS is conducted every four years."
        ),
        "working_partitions": {
            "years": [1991, 1994, 1998, 2002, 2006, 2010, 2014, 2018]
        },
        "keywords": sorted(
            {
                "eia",
                "manufacturing",
                "MECS",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eiarecs": {
        "title": "EIA RECS -- Residential Energy Consumption Survey",
        "path": "https://www.eia.gov/consumption/residential/",
        "description": (
            "EIA administers the Residential Energy Consumption Survey (RECS) to a "
            "nationally representative sample of housing units. Traditionally, "
            "specially trained interviewers collect energy characteristics on the "
            "housing unit, usage patterns, and household demographics. For the 2020 "
            "survey cycle, EIA used Web and mail forms to collect detailed information "
            "on household energy characteristics. This information is combined with "
            "data from energy suppliers to these homes to estimate energy costs and "
            "usage for heating, cooling, appliances and other end uses — information "
            "critical to meeting future energy demand and improving efficiency and "
            "building design."
        ),
        "working_partitions": {
            "years": [2009, 2015, 2020]  # Only PDFs: 1993, 1997, 2001, 2005
        },
        "keywords": sorted(
            {
                "eia",
                "recs",
                "residential",
                "household",
                "building",
                "energy",
                "consumption",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eiasteo": {
        "title": "EIA STEO -- Short-Term Energy Outlook",
        "path": "https://www.eia.gov/outlooks/steo/",
        "description": (
            "The Short Term Energy Outlook is a monthly report of the U.S. Energy "
            "Information Administration with forecasts and history of energy production, "
            "consumption, and trade for electricity, petroleum, natural gas, coal, "
            "nuclear, and renewable sources."
        ),
        "working_partitions": {
            "year": [
                int(str(y))
                for y in pd.period_range(
                    start="1983-01", end=pd.to_datetime("today"), freq="Y"
                )
            ]
        },
        "keywords": sorted(
            set(
                KEYWORDS["eia"]
                + [
                    "short term energy outlook",
                    "steo",
                    "forecast",
                    "projection",
                    "united states",
                    "production",
                    "consumption",
                    "trade",
                    "electricity",
                    "petroleum",
                    "natural gas",
                    "coal",
                    "nuclear",
                    "renewable",
                    "hydroelectric",
                    "wind",
                    "solar",
                ]
            )
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "eiawater": {
        "title": "EIA Thermoelectric Cooling Water",
        "path": "https://www.eia.gov/electricity/data/water",
        "description": (
            "Monthly cooling water usage by generator and boiler. Data "
            "collected in conjunction with the EIA-860 and EIA-923."
        ),
        "keywords": sorted(
            set(
                KEYWORDS["eia"]
                + KEYWORDS["us_govt"]
                + [
                    "water",
                    "thermoelectric",
                    "cooling water",
                    "water usage",
                    "coolant",
                    "water energy nexus",
                    "energy water nexus",
                ]
            )
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "infoelectric@eia.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "mshamines": {
        "title": "Mine Safety and Health Administration (MSHA) Mines",
        "path": "https://arlweb.msha.gov/OpenGovernmentData/OGIMSHA.asp",
        "description": (
            "The Mine dataset lists all Coal and Metal/Non-Metal mines under MSHA's "
            "jurisdiction. It includes such information as the current status of each "
            "mine (Active, Abandoned, NonProducing, etc.), the current owner and "
            "operating company, commodity codes and physical attributes of the mine."
        ),
        "keywords": sorted(
            KEYWORDS["us_govt"]
            + [
                "msha",
                "mshamines",
                "mine safety and health administration",
                "mines",
                "mining",
                "coal",
                "metal",
                "department of labor",
                "safety",
                "accident",
            ]
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "usgsuswtdb": {
        "title": "USGS USWTDB - U.S. Wind Turbine Database",
        "path": "https://energy.usgs.gov/uswtdb/",
        "description": (
            "The United States Wind Turbine Database (USWTDB) provides the locations "
            "of land-based and offshore wind turbines in the United States, "
            "corresponding wind project information, and turbine technical "
            "specifications. Wind turbine records are collected and compiled from "
            "various public and private sources, digitized and position-verified from "
            "aerial imagery, and quality checked. The USWTDB is available for download "
            "in a variety of tabular and geospatial file formats, to meet a range of "
            "user/software needs. Dynamic web services are available for users that wish "
            "to access the USWTDB as a Representational State Transfer Services (RESTful) "
            "web service."
        ),
        "working_partitions": {
            "year_months": [
                "2018-04",
                "2018-07",
                "2018-10",
                "2019-01",
                "2019-04",
                "2019-07",
                "2019-10",
                "2020-01",
                "2020-04",
                "2020-05",
                "2020-07",
                "2020-10",
                "2021-01",
                "2021-04",
                "2021-07",
                "2021-11",
                "2022-01",
                "2022-04",
                "2022-07",
                "2022-10",
                "2023-01",
                "2023-05",
                "2023-11",
                "2024-05",
                "2024-11",
            ]  # these are almost year_quarters but not quite....
        },
        "keywords": sorted(
            {
                "usgs",
                "uswtdb",
                "wind",
                "wind turbines",
                "spatial",
                "gis",
                "geospatial",
                "geometry",
                "renewable",
                "electricity",
                "generation",
                "energy",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
        "email": "uswtdb@lbl.gov",
    },
    "usgsuspvdb": {
        "title": "USGS USPVDB -- U.S. Large-Scale Solar Photovoltaic Database",
        "path": "https://energy.usgs.gov/uspvdb/",
        "description": (
            "The United States Large-Scale Solar Photovoltaic Database (USPVDB) provides "
            "the locations and array boundaries of U.S. ground-mounted photovoltaic (PV) "
            "facilities with capacity of 1 megawatt or more. It includes corresponding PV "
            "facility information, including panel type, site type, and initial year of "
            "operation. The creation of this database was jointly funded by the U.S. "
            "Department of Energy (DOE) Solar Energy Technologies Office (SETO) via the "
            "Lawrence Berkeley National Laboratory (LBNL) Energy Markets and Policy "
            "Department, and the U.S. Geological Survey (USGS) Energy Resources Program. "
            "The PV facility records are collected from the U.S. Energy Information "
            "Administration (EIA), position-verified and digitized from aerial imagery, "
            "and checked for quality. EIA facility data are supplemented with additional "
            "attributes obtained from public sources."
        ),
        "working_partitions": {"years": [2023, 2024]},
        "keywords": sorted(
            {
                "usgs",
                "uspvdb",
                "solar",
                "pv",
                "photovoltaic",
                "doe",
                "seto",
                "lbnl",
                "spatial",
                "gis",
                "geospatial",
                "geometry",
                "renewable",
                "electricity",
                "generation",
                "energy",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
        "email": "uspvdb@lbl.gov",
    },
    "epaegrid": {
        "title": "EPA eGRID -- Emissions & Generation Resource Integrated Database",
        "path": "https://www.epa.gov/egrid",
        "description": (
            "The Emissions & Generation Resource Integrated Database (eGRID) is a "
            "comprehensive source of data from EPA's Clean Air Power Sector Programs on "
            "the environmental characteristics of almost all electric power generated in "
            "the United States. The data includes emissions, emission rates, generation, "
            "heat input, resource mix, and many other attributes. eGRID is typically used "
            "for greenhouse gas registries and inventories, carbon footprints for "
            "electricity purchases, consumer information disclosure, emission inventories "
            "and standards, power market changes, and avoided emission estimates."
        ),
        "working_partitions": {"years": [2018, 2019, 2020, 2021, 2022, 2023]},
        "keywords": sorted(
            {
                "epa",
                "egrid",
                "emissions",
                "greenhouse gas",
                "heat input",
                "resource mix",
                "carbon footprint",
                "avoided emissions",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "doeiraec": {
        "title": "DOE -- IRA Energy Community Data Layers",
        "path": "https://edx.netl.doe.gov/dataset/ira-energy-community-data-layers",
        "description": (
            "An IRA Energy Community refers to areas designated under the U.S. Inflation Reduction "
            "Act (IRA) as eligible for special incentives to promote clean energy development. These "
            "communities are typically regions impacted by the transition away from fossil fuels, "
            "such as those with closed coal mines or retired coal-fired power plants. The designation "
            "aims to boost local economies and job creation by attracting renewable energy projects "
            "like wind, solar, and battery storage, often offering enhanced tax credits to developers "
            "working in these areas."
            "This source contains data for two types of potentially qualifying energy communities: 1) "
            "Census tracts and directly adjoining tracts that have had coal mine closures since 1999 "
            "or coal-fired electric generating unit retirements since 2009. These census tracts qualify "
            "as energy communities. 2) Metropolitan statistical areas (MSAs) and non-metropolitan statistical "
            "areas (non-MSAs) that are energy communities for 2023 and 2024, along with their fossil "
            "fuel employment (FFE) status."
        ),
        "working_partitions": {"years": [2024]},
        "keywords": sorted(
            {
                "energy community",
                "coal",
                "mines",
                "closure",
                "ira",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
        "email": "briggs.white@netl.doe.gov",
    },
    "epadcejp": {
        "title": "EPA -- Disadvantaged Community Energy Justice Program",
        "path": "https://www.epa.gov/ejscreen/technical-information-and-data-downloads",
        "description": (
            "This dataset denotes whether a region is considered a disadvantaged community based on "
            "the EPA's Energy Justice Program. An EPA Disadvantaged Community under the Energy Justice "
            "Program is identified based on four key factors: environmental challenges like high pollution "
            "exposure, economic hardships such as low income or high unemployment, social vulnerabilities "
            "including health disparities and minority status, and geographic disadvantages in rural, urban, "
            "or remote areas. These criteria ensure that support is directed to communities facing systemic "
            "inequities and the greatest need for clean energy and environmental investments."
        ),
        "working_partitions": {},  # not 100% sure
        "keywords": sorted(
            {"energy", "community", "ira", "environment", "justice", "epa"}
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "epamats": {
        "title": "EPA MATS -- Mercury and Air Toxics Standards",
        "path": "https://www.epa.gov/stationary-sources-air-pollution/mercury-and-air-toxics-standards",
        "description": (
            "The EPA Mercury and Air Toxics Standards (MATS) dataset provides detailed information on emissions "
            "of hazardous air pollutants, specifically mercury and other toxic substances, from power plants in "
            "the United States. Established by the U.S. Environmental Protection Agency (EPA) under the Clean Air "
            "Act, MATS aims to reduce air pollution and its associated health risks by setting limits on the "
            "emissions of mercury, arsenic, acid gases, and other pollutants from coal- and oil-fired power "
            "plants. The dataset typically includes metrics such as emission levels, compliance testing results, "
            "facility locations, and operational data. It serves as a critical resource for policymakers, "
            "researchers, and environmental organizations to assess the effectiveness of pollution control "
            "measures, monitor compliance, and evaluate the environmental and public health impacts of power "
            "plant emissions."
        ),
        "working_partitions": {
            "years": [
                2015,
                2016,
                2017,
                2018,
                2019,
                2020,
                2021,
                2022,
            ]
        },
        "keywords": sorted(
            {"mercury", "toxics", "standards", "air", "environment", "epa"}
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "epapcap": {
        "title": "EPA PCAP -- Priority Climate Action Plan",
        "path": "https://www.epa.gov/inflation-reduction-act/priority-climate-action-plan-directory",
        "description": (
            "EPA’s Priority Climate Action Plan (PCAP) Directory organizes data collected from 211 "
            "PCAPs submitted by states, Metropolitan Statistical Areas (MSAs), Tribes, and territories "
            "under EPA’s Climate Pollution Reduction Grants (CPRG) program. PCAPs are a compilation "
            "of each jurisdiction’s identified priority actions (or measures) to reduce greenhouse "
            "gas (GHG) emissions. The directory presents information from more than 30 data categories "
            "related to GHG inventories, GHG reduction measures, benefits for low-income and "
            "disadvantaged communities (LIDACs), and other PCAP elements."
        ),
        "working_partitions": {},
        "keywords": sorted({"emissions", "ghg", "epa", "pcap", "cprg"}),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "CPRG@epa.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "ferctaxpkg": {
        "title": "FERC XBRL Taxonomy Packages",
        "path": "https://ecollection.ferc.gov/taxonomyHistory",
        "description": (
            "The Federal Energy Regulatory Commission (FERC) publishes a package of "
            "supporting files with each version of the XBRL taxonomies for Forms 1, 2, "
            "6, 60 and 714. Each package contains the complete taxonomy, blank copies "
            "of the forms, sample filings, the templates used to render filings, and "
            "the validation rules. The packages for Forms 1, 2 and 6 also cover Forms "
            "1-F, 2-A, 3-Q and 6-Q. Catalyst Cooperative downloaded the packages by "
            "hand, because FERC's site blocks automated access."
        ),
        "working_partitions": {
            "forms": ["ferc1", "ferc2", "ferc6", "ferc60", "ferc714"],
            "versions": [
                "2022-01-01",
                "2022-04-01",
                "2023-04-01",
                "2023-11-01",
                "2024-04-01",
                "2025-04-01",
                "2026-04-01",
            ],
        },
        "keywords": sorted(
            {
                "blank forms",
                "federal energy regulatory commission",
                "ferc",
                "ferc1",
                "ferc2",
                "ferc6",
                "ferc60",
                "ferc714",
                "taxonomy",
                "xbrl",
            }
            | set(KEYWORDS["us_govt"])
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "nrelefs": {
        "title": "NREL EFS -- Electrification Futures Study",
        "path": "https://www.nrel.gov/analysis/electrification-futures.html",
        "description": (
            "The Electrification Futures Study (EFS) is a multi-year study conducted by NREL "
            "and its research partners—Electric Power Research Institute, Evolved Energy Research, "
            "Lawrence Berkeley National Laboratory, Northern Arizona University, and Oak Ridge National "
            "Laboratory. EFS used multiple analytic tools and models to develop and assess "
            "electrification scenarios designed to quantify potential energy, economic, "
            "and environmental impacts to the U.S. power system and broader economy. There are six reports "
            "comprising the EFS, with the final report released in May 2021."
        ),
        "working_partitions": {
            "report_number": set(range(1, 7)),
            "document_type": ["data", "technical_report", "presentation"],
        },
        "keywords": sorted(
            {"doe", "lead", "low income", "energy affordability", "energy burden"}
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "nrelsiting": {
        "title": "NREL Renewable Energy Siting Lab Data",
        "path": "https://data.openei.org/siting_lab",
        "description": (
            "This repository contains all data produced by the NREL Renewable Energy Siting Lab. "
            "The Siting Lab offers information on solar energy siting regulations and zoning ordinances, "
            "as well as supply curve data. Documentation particular to each dataset can be found in the "
            "relevant dataset zipfile."
        ),
        "working_partitions": {},
        "keywords": sorted(
            {
                "nrel",
                "siting",
                "supply curves",
                "pv",
                "solar",
                "wind",
                "ordinances",
                "setbacks",
                "nexrad",
                "moratoriums",
            }
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "nrelss": {
        "title": "NREL Standard Scenarios",
        "path": "https://www.nrel.gov/analysis/standard-scenarios.html",
        "description": (
            "NREL's Standard Scenarios are a suite of forward-looking scenarios of the U.S. "
            "power sector that are updated annually to support and inform energy analysis. "
            "The Standard Scenarios are simulated using the Regional Energy Deployment System "
            "and Distributed Generation Market Demand Model capacity expansion models and are "
            "updated each year to provide timely information regarding power sector evolution. "
            "The scenarios have been designed to capture a range of possible power system "
            "futures and consider a variety of factors from high vehicle electrification to "
            "major cost declines for electricity generation technologies (e.g., using cost "
            "inputs from the Annual Technology Baseline). "
            "For select scenarios, the models are run using the PLEXOS software and the "
            "Cambium tool that assembles structured data sets of hourly cost, emissions, and "
            "operational data for modeled futures. Results are available using the Scenario "
            "Viewer and Data Downloader."
        ),
        "source_file_dict": {
            "source_format": "CSV",
        },
        "working_partitions": {
            "years": list(range(2016, 2025)),
        },
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
        "keywords": sorted(
            set(
                [
                    "nrel",
                    "standard scenarios",
                ]
                + KEYWORDS["us_govt"]
                + KEYWORDS["electricity"]
            )
        ),
        "license_raw": LICENSES["cc-by-4.0"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "Brian.Sergi@nlr.gov",
    },
    "nrelsts": {
        "title": "NREL STS -- Sharing the Sun Community Solar Project Data",
        "path": "https://data.nrel.gov/submissions/244",
        "description": (
            "The NREL Sharing the Sun Community Solar Project Data "
            "represents a list of community solar projects, as well as the "
            "low-income (LI) and low- and moderate-income (LMI) provisions "
            "for both complete and pending projects identified through various "
            "sources. The dataset is updated multiple times per year."
        ),
        "working_partitions": {},
        "keywords": sorted({"solar", "nrel", "community"}),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "email": "sharingthesun@nlr.gov",
        "contributors": [CONTRIBUTORS["catalyst-cooperative"]],
    },
    "pacificorpqueue": {
        "title": "PacifiCorp Generation Interconnection Queue",
        "path": "https://www.oasis.oati.com/woa/docs/PPW/",
        "description": (
            "PacifiCorp's generator interconnection queue, as posted on its Open "
            "Access Same-Time Information System (OASIS) site, which is hosted by "
            "Open Access Technology International (OATI). FERC's pro forma "
            "interconnection procedures require transmission providers to keep a "
            "list of all interconnection requests on OASIS, including each "
            "request's size, location, point of interconnection, requested "
            "in-service date and status. PacifiCorp publishes each queue as an HTML "
            "page: one per cluster study, plus its serial, surplus, provisional, "
            "fast-track and other queues, and archive pages for serial requests that "
            "were withdrawn or went into service. The postings record a request's current status but generally not when it "
            "changed, so successive archived versions preserve a history that no "
            "single posting contains."
        ),
        "working_partitions": {},
        "keywords": sorted(
            set(
                [
                    "pacificorp",
                    "interconnection",
                    "interconnection queue",
                    "generator interconnection",
                    "cluster study",
                    "oasis",
                    "oati",
                    "ferc",
                ]
                + KEYWORDS["electricity"]
            )
        ),
        "license_raw": LICENSES["pd-mark"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [
            CONTRIBUTORS["catalyst-cooperative"],
            ADDL_CONTRIBUTORS["noah-parsons"],
        ],
    },
    "wapaqueue": {
        "title": "Western Area Power Administration Interconnection Queues",
        "path": "https://www.oasis.oati.com/woa/docs/WAPA/",
        "description": (
            "Generator interconnection queues of the Western Area Power Administration "
            "(WAPA), as posted on its regions' Open Access Same-Time Information "
            "System (OASIS) sites, which are hosted by Open Access Technology "
            "International (OATI). WAPA's Desert Southwest region posts its generator "
            "interconnection queue, the Mead-Phoenix Project queue, and quarterly "
            "statistics on withdrawals from its queue; its Sierra Nevada region posts "
            "one public queue, which also covers lines and loads and includes withdrawn "
            "requests. All are PDFs. WAPA's other regions listed no queue "
            "on these sites when they were checked in December 2026. Each posting "
            "replaces the one before it, so successive archived versions preserve a "
            "history that no single posting contains."
        ),
        "working_partitions": {},
        "keywords": sorted(
            set(
                [
                    "wapa",
                    "western area power administration",
                    "desert southwest",
                    "sierra nevada",
                    "mead-phoenix",
                    "interconnection",
                    "interconnection queue",
                    "generator interconnection",
                    "oasis",
                    "oati",
                ]
                + KEYWORDS["electricity"]
            )
        ),
        "license_raw": LICENSES["us-govt"],
        "license_pudl": LICENSES["cc-by-4.0"],
        "contributors": [
            CONTRIBUTORS["catalyst-cooperative"],
            ADDL_CONTRIBUTORS["noah-parsons"],
        ],
    },
} | {f"nrelcambium{year}": nrel_cambium_generator(year) for year in range(2020, 2025)}
