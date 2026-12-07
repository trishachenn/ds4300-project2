from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    BooleanType,
    ArrayType,
    MapType
)


# Helper functions
def string_fields(names):
    return [StructField(name, StringType()) for name in names]


def boolean_fields(names):
    return [StructField(name, BooleanType()) for name in names]


# WDI schema
wdi_schema = StructType(
    string_fields([
        "Country Name",
        "Country Code",
        "Indicator Name",
        "Indicator Code"
    ]) +
    [
        StructField(str(year), DoubleType())
        for year in range(1960, 2026)
    ]
)


# HDI schema
hdi_schema = StructType([
    StructField("Entity", StringType()),
    StructField("Code", StringType()),
    StructField("Year", IntegerType()),
    StructField("Human Development Index", DoubleType()),
    StructField("World region according to OWID", StringType())
])


# Reusable REST Countries schemas
string_array = ArrayType(StringType())

coordinates_schema = StructType([
    StructField("lat", DoubleType()),
    StructField("lng", DoubleType())
])

name_schema = StructType(
    string_fields(["common", "official"])
)

day_month_schema = StructType([
    StructField("day", IntegerType()),
    StructField("month", IntegerType())
])

capital_schema = StructType([
    StructField("name", StringType()),
    StructField("coordinates", coordinates_schema),
    StructField("attributes", StructType(
        boolean_fields([
            "administrative", "constitutional",
            "executive", "judicial",
            "legislative", "primary"
        ])
    ))
])

currency_schema = StructType(
    string_fields(["code", "name", "symbol"])
)

language_schema = StructType(
    string_fields([
        "bcp47", "iso639_1", "iso639_2b",
        "iso639_2t", "iso639_3",
        "name", "native_name"
    ])
)


# REST Countries schema
countries_schema = StructType([
    StructField("_id", StructType(
        string_fields(["$oid"])
    )),

    StructField("_meta", StructType([
        StructField("lastUpdatedTimestamp", LongType())
    ])),

    StructField("area", StructType([
        StructField("kilometers", DoubleType()),
        StructField("miles", DoubleType())
    ])),

    StructField("assets", string_array),
    StructField("borders", string_array),
    StructField("calling_codes", string_array),
    StructField("capitals", ArrayType(capital_schema)),

    StructField("cars", StructType([
        StructField("driving_side", StringType()),
        StructField("signs", string_array)
    ])),

    StructField("classification", StructType(
        boolean_fields([
            "dependency", "disputed", "sovereign",
            "un_member", "un_observer"
        ]) +
        string_fields(["dependency_type", "iso_status"])
    )),

    StructField("codes", StructType(
        string_fields([
            "alpha_2", "alpha_3", "ccn3",
            "cioc", "fifa", "fips", "gec"
        ])
    )),

    StructField("continents", string_array),
    StructField("coordinates", coordinates_schema),
    StructField("currencies", ArrayType(currency_schema)),

    StructField("date", StructType([
        StructField("academic_year_start", day_month_schema),

        StructField("fiscal_year_start", StructType([
            StructField("corporate", StructType([
                StructField("basis", StringType()),
                StructField("day", IntegerType()),
                StructField("month", IntegerType())
            ])),
            StructField("government", day_month_schema),
            StructField("personal", day_month_schema)
        ])),

        StructField("start_of_week", StringType())
    ])),

    StructField("demonyms", MapType(
        StringType(),
        StructType(string_fields(["f", "m"]))
    )),

    StructField("descriptions", StructType(
        string_fields(["long", "short"])
    )),

    StructField("economy", StructType([
        StructField("gini_coefficient", MapType(
            StringType(), DoubleType()
        ))
    ])),

    StructField("flag", StructType([
        StructField("colors", StructType([
            StructField("dominant", StringType()),
            StructField("prominent", StringType()),

            StructField("palette", ArrayType(StructType([
                StructField("hex", StringType()),
                StructField("proportion", DoubleType())
            ]))),

            StructField("swatches", StructType(
                string_fields([
                    "dark_muted", "dark_vibrant",
                    "light_muted", "light_vibrant",
                    "muted", "vibrant"
                ])
            ))
        ]))
    ] + string_fields([
        "description", "emoji", "html_entity",
        "unicode", "url_png", "url_svg"
    ]))),

    StructField("government_type", StringType()),
    StructField("landlocked", BooleanType()),
    StructField("languages", ArrayType(language_schema)),

    StructField("leaders", ArrayType(StructType(
        string_fields(["message", "sample"])
    ))),

    StructField("links", StructType(
        string_fields([
            "google_maps", "official",
            "open_street_maps", "wikipedia"
        ])
    )),

    StructField("memberships", StructType(
        boolean_fields([
            "african_union", "arab_league", "asean",
            "brics", "commonwealth", "eu", "eurozone",
            "g20", "g7", "nato", "oecd", "opec",
            "schengen", "un"
        ])
    )),

    StructField("names", StructType([
        StructField("alternates", string_array),
        StructField("common", StringType()),
        StructField("official", StringType()),

        StructField("native", MapType(
            StringType(), name_schema
        )),

        StructField("translations", MapType(
            StringType(), name_schema
        ))
    ])),

    StructField("number_format", StructType(
        string_fields([
            "decimal_separator", "thousands_separator"
        ])
    )),

    StructField("parent", StructType(
        string_fields(["alpha_2", "alpha_3"])
    )),

    StructField("population", LongType()),

    StructField("postal_code", StructType(
        string_fields(["format", "regex"])
    )),

    StructField("region", StringType()),
    StructField("subregion", StringType()),
    StructField("timezones", string_array),
    StructField("tlds", string_array),

    StructField("units", StructType(
        string_fields([
            "measurement_system", "temperature_scale"
        ])
    )),

    StructField("uuid", StringType())
])