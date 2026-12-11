```
uv python install 3.14

deactivate

rm -rf .venv

uv venv --python 3.14

uv pip install --python .venv/Scripts/python.exe -r requirements.txt
```
