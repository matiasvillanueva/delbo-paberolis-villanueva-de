from bronze.ingest_weather import (
    OriginStats,
    WeatherTarget,
    coordinates_by_code,
    select_top_origins,
)


def test_top_origins_ranks_only_airports_with_coordinates():
    year = ("2015-01-01", "2015-12-31")
    stats = [
        OriginStats("10397", 900, "2015-10-01", "2015-10-31"),  # id numérico de octubre
        OriginStats("ECP", 500, *year),  # aeropuerto sin coordenada en airports.csv
        OriginStats("ATL", 300, *year),
        OriginStats("ORD", 200, *year),
        OriginStats("DFW", 200, *year),
        OriginStats("LAX", 100, *year),
    ]
    coordinates = coordinates_by_code(
        [
            ("ATL", "33.64044", "-84.42694"),
            ("ORD", "41.9796", "-87.90446"),
            ("DFW", "32.89595", "-97.0372"),
            ("LAX", "33.94254", "-118.40807"),
            ("ECP", None, None),
            ("PBG", "", ""),
        ]
    )

    targets = select_top_origins(stats, coordinates, top_n=3)

    # Los dos orígenes con más vuelos no tienen coordenada y no ocupan lugar.
    # ORD y DFW empatan en vuelos y se ordenan por código.
    assert [target.code for target in targets] == ["ATL", "DFW", "ORD"]
    assert targets[0] == WeatherTarget("ATL", 33.64044, -84.42694, *year)
