Option Explicit
Dim sh, fso, root
Set sh = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")
root = fso.GetParentFolderName(WScript.ScriptFullName)
sh.CurrentDirectory = root
' PixelForge quality gate: matched-source benchmark + unit tests, hidden (no console window).
' Results: _benchmarks\quality-gate.log / quality-gate.json and _benchmarks\representative-v1020\report\results.json
sh.Run "cmd /c .venv\Scripts\python.exe tools\run_quality_gate.py --screen screen2 --cleanup-screen", 0, False
