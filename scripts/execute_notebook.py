"""Execute the main notebook and retain partial outputs if a check fails."""
from pathlib import Path
import nbformat
from nbclient import NotebookClient

root = Path(__file__).resolve().parents[1]
notebook = nbformat.read(root / "Campus_Energy_Pulse.ipynb", as_version=4)
output = root / "artifacts/Campus_Energy_Pulse_Executed.ipynb"
output.parent.mkdir(parents=True, exist_ok=True)
try:
    NotebookClient(notebook, timeout=2400, kernel_name="python3", resources={"metadata": {"path": str(root)}}).execute()
finally:
    nbformat.write(notebook, output)
