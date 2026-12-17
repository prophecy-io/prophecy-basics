import builtins
from typing import Optional

from pyspark.sql.functions import col

builtins.Optional = Optional
builtins.col = col
