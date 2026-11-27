from .bidmc import BIDMCSource
from .butppg import BUTPPGSource
from .circor import CirCorSource
from .icbhi import ICBHISource
from .nih_cxr14 import NIHCXR14Source
from .vitaldb import VitalDBSource

FACTORIES = {"bidmc": BIDMCSource, "butppg": BUTPPGSource, "vitaldb": VitalDBSource, "circor": CirCorSource, "icbhi": ICBHISource, "nih_cxr14": NIHCXR14Source}

def names(): return list(FACTORIES)
def make(name): return FACTORIES[name]()
