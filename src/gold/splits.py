"""Partición temporal de la tabla de entrenamiento. Las fechas se comparan como texto ISO."""

TRAIN = "train"
VALIDATION = "validation"
TEST = "test"


def dataset_split(flight_date: str, train_end: str, valid_end: str) -> str:
    """Parte a la que pertenece un vuelo según su fecha.

    train_end y valid_end son inclusivos. Un vuelo posterior a valid_end va a prueba.
    """
    if flight_date <= train_end:
        return TRAIN
    if flight_date <= valid_end:
        return VALIDATION
    return TEST
