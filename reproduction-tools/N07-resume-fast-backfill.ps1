param([ValidateRange(3,12)][int]$StartMonth=3,[ValidateRange(3,12)][int]$EndMonth=3)
$ErrorActionPreference = 'Stop'
if ($StartMonth -gt $EndMonth) { throw 'Invalid month range' }
$repo = "$HOME\environmental-event-bigdata-v1.0.1"
$python = "$HOME\environmental-event-bigdata-integration\.venv\Scripts\python.exe"
$runtime = "$HOME\Downloads\N07-fast-runtime-v1"
$inventory = "$HOME\Downloads\N07-reviewed-bucket-inventory.csv"
$metadata = "$HOME\Downloads\N07-bulk-metadata-extra-20261130-185113.zip"
$cache = "$HOME\Downloads\N07-inventory-cache"
$archive = "$HOME\Downloads\N07-historical-archive"
$reports = "$HOME\Downloads\N07-fast-reports-v1"
$pilot = "$HOME\Downloads\N07-event-preview-20261130-211234\N07-event-preview-result.json"
$db = "$archive\n07-isolated-preview.sqlite3"
$image = 'environmental-bigdata-processing:baseline-3b20d5c'
foreach ($path in @($python,$inventory,$metadata,$db,$pilot)) {
    if (!(Test-Path -LiteralPath $path -PathType Leaf)) { throw "Missing file: $path" }
}
if ((Get-FileHash -LiteralPath $inventory -Algorithm SHA256).Hash.ToLowerInvariant() -ne 'a5d71c548ef238a6f1a39a37d71bd6408b164b3458f8b29d880ef9e5b5c6f9b8') { throw 'Inventory mismatch' }
Write-Host '=== PREPARE FROZEN ISOLATED RUNTIME ==='
@'
import sys, json, hashlib, shutil, tempfile, base64
from pathlib import Path
repo, dest = map(Path,sys.argv[1:])
sha=lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
legacy_hash='003497aa99e708ed698c187ce5689ceac3cb5040dba36daec49faa116eedd2df'
config_hash='bd4a422705069b639f4587d4139418ca71bc007a490cb58f3d61e9ebb6df850d'
fast_hash='6a7108355319ac9b847d8286007503853e2387395357abd545a63ed28f6cd837'
fast_cfg_hash='b5a9c101d0e18c4142e75cd5a13447fa1aa36edf617dfab18b42418f785c26ed'
fire=Path('src/events/fire_detection.py'); config=Path('configs/project.yaml')
if sha(repo/fire)!=legacy_hash or sha(repo/config)!=config_hash:
    raise SystemExit('Original fire code or configuration differs from accepted version; no overwrite')
manifest='n07-runtime-manifest.json'
def inventory(path):
    return {p.relative_to(path).as_posix():sha(p) for p in sorted(path.rglob('*')) if p.is_file() and p.name!=manifest and '__pycache__' not in p.parts and '.pytest_cache' not in p.parts}
if dest.exists():
    saved=json.loads((dest/manifest).read_bytes())
    if saved!=inventory(dest) or sha(dest/fire)!=fast_hash or sha(dest/config)!=fast_cfg_hash:
        raise SystemExit('Fast runtime differs from frozen manifest; no overwrite')
    print('FAST_RUNTIME_REUSED'); sys.exit(0)
with tempfile.TemporaryDirectory(dir=dest.parent,prefix='n07-fast-build-') as tmp:
    work=Path(tmp)/'runtime'; work.mkdir()
    for folder, suffix in [('scripts','.py'),('src','.py'),('tests','.py'),('contracts','.json'),('fixtures','.json')]:
        for p in (repo/folder).rglob('*'+suffix):
            if p.is_symlink() or '__pycache__' in p.parts: continue
            target=work/p.relative_to(repo); target.parent.mkdir(parents=True,exist_ok=True); shutil.copyfile(p,target)
    (work/config).parent.mkdir(parents=True,exist_ok=True)
    raw=(repo/config).read_bytes(); assert raw.count(b'max_fire_candidates: 5000')==1
    (work/config).write_bytes(raw.replace(b'max_fire_candidates: 5000',b'max_fire_candidates: 10000'))
    shutil.copyfile(repo/fire,work/'legacy_fire_detection.py')
    (work/fire).write_bytes(base64.b64decode('CiIiIkZpcmUgY2FuZGlkYXRlIGZpbHRlcmluZyBhbmQgU1QtREJTQ0FOIGNsdXN0ZXJpbmcgKE1WUCB2MSkuIiIiCgppbXBvcnQgbWF0aApmcm9tIGNvbGxlY3Rpb25zIGltcG9ydCBkZXF1ZQpmcm9tIGRhdGV0aW1lIGltcG9ydCB0aW1lZGVsdGEKCmZyb20gc3JjLmNvbW1vbi52YWxpZGF0aW9uIGltcG9ydCB0aW1lc3RhbXAKCgpFQVJUSF9SQURJVVNfS00gPSA2MzcxLjAwODgKCgojIDEuIEtpZW0gdHJhIHRvYSBkbyBob3AgbGUKZGVmIF92YWxpZF9jb29yZGluYXRlKHZhbHVlLCBsb3dlciwgdXBwZXIpOgogICAgcmV0dXJuICgKICAgICAgICB0eXBlKHZhbHVlKSBpbiAoaW50LCBmbG9hdCkKICAgICAgICBhbmQgbWF0aC5pc2Zpbml0ZSh2YWx1ZSkKICAgICAgICBhbmQgbG93ZXIgPD0gdmFsdWUgPD0gdXBwZXIKICAgICkKCgojIDIuIFRpbmgga2hvYW5nIGNhY2ggZGlhIGx5CmRlZiBoYXZlcnNpbmVfZGlzdGFuY2Vfa20obGF0MSwgbG9uMSwgbGF0MiwgbG9uMik6CiAgICAiIiJDYWxjdWxhdGUgdGhlIGdyZWF0LWNpcmNsZSBkaXN0YW5jZSBiZXR3ZWVuIHR3byBHUFMgcG9pbnRzLiIiIgoKICAgIGZvciBsYXQgaW4gKGxhdDEsIGxhdDIpOgogICAgICAgIGlmIG5vdCBfdmFsaWRfY29vcmRpbmF0ZShsYXQsIC05MCwgOTApOgogICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJJbnZhbGlkIGxhdGl0dWRlIikKCiAgICBmb3IgbG9uIGluIChsb24xLCBsb24yKToKICAgICAgICBpZiBub3QgX3ZhbGlkX2Nvb3JkaW5hdGUobG9uLCAtMTgwLCAxODApOgogICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJJbnZhbGlkIGxvbmdpdHVkZSIpCgogICAgbGF0MV9yYWQgPSBtYXRoLnJhZGlhbnMobGF0MSkKICAgIGxvbjFfcmFkID0gbWF0aC5yYWRpYW5zKGxvbjEpCiAgICBsYXQyX3JhZCA9IG1hdGgucmFkaWFucyhsYXQyKQogICAgbG9uMl9yYWQgPSBtYXRoLnJhZGlhbnMobG9uMikKCiAgICBkZWx0YV9sYXQgPSBsYXQyX3JhZCAtIGxhdDFfcmFkCiAgICBkZWx0YV9sb24gPSBsb24yX3JhZCAtIGxvbjFfcmFkCgogICAgYSA9ICgKICAgICAgICBtYXRoLnNpbihkZWx0YV9sYXQgLyAyKSAqKiAyCiAgICAgICAgKyBtYXRoLmNvcyhsYXQxX3JhZCkgKiBtYXRoLmNvcyhsYXQyX3JhZCkKICAgICAgICAqIG1hdGguc2luKGRlbHRhX2xvbiAvIDIpICoqIDIKICAgICkKCiAgICBhID0gbWluKDEuMCwgbWF4KDAuMCwgYSkpCgogICAgcmV0dXJuIDIgKiBFQVJUSF9SQURJVVNfS00gKiBtYXRoLmFzaW4obWF0aC5zcXJ0KGEpKQoKCiMgMy4gTG9jIGhvdHNwb3QgY2FuZGlkYXRlCmRlZiBmaWx0ZXJfZmlyZV9jYW5kaWRhdGVzKGhvdHNwb3RzLCBjb25maWcpOgogICAgIiIiS2VlcCBlbGlnaWJsZSBvYnNlcnZhdGlvbnMgYW5kIHJlcG9ydCBleGNsdWRlZCByZWNvcmRzLiIiIgoKICAgIGFjY2VwdGVkX2NvbmZpZGVuY2UgPSBzZXQoCiAgICAgICAgY29uZmlnWyJhbGdvcml0aG1zIl1bImZpcmUiXVsiYWNjZXB0ZWRfY29uZmlkZW5jZSJdCiAgICApCgogICAgY291bnRzID0gewogICAgICAgICJ0b3RhbCI6IDAsCiAgICAgICAgImFjY2VwdGVkIjogMCwKICAgICAgICAicmVqZWN0ZWRfY29uZmlkZW5jZSI6IDAsCiAgICAgICAgInJlamVjdGVkX2ludmFsaWQiOiAwLAogICAgfQoKICAgIGNhbmRpZGF0ZXMgPSBbXQogICAgc2Vlbl9pZHMgPSBzZXQoKQoKICAgIGZvciBob3RzcG90IGluIGhvdHNwb3RzOgogICAgICAgIGNvdW50c1sidG90YWwiXSArPSAxCgogICAgICAgIGhvdHNwb3RfaWQgPSBob3RzcG90LmdldCgiaG90c3BvdF9pZCIpCgogICAgICAgIGlmIG5vdCBpc2luc3RhbmNlKGhvdHNwb3RfaWQsIHN0cikgb3Igbm90IGhvdHNwb3RfaWQuc3RyaXAoKToKICAgICAgICAgICAgY291bnRzWyJyZWplY3RlZF9pbnZhbGlkIl0gKz0gMQogICAgICAgICAgICBjb250aW51ZQoKICAgICAgICBpZiBob3RzcG90X2lkIGluIHNlZW5faWRzOgogICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKGYiRHVwbGljYXRlIGhvdHNwb3RfaWQ6IHtob3RzcG90X2lkfSIpCgogICAgICAgIHNlZW5faWRzLmFkZChob3RzcG90X2lkKQoKICAgICAgICByYXdfY29uZmlkZW5jZSA9IGhvdHNwb3QuZ2V0KCJjb25maWRlbmNlX3JhdyIpCgogICAgICAgIGNvbmZpZGVuY2UgPSAoCiAgICAgICAgICAgIHJhd19jb25maWRlbmNlLnN0cmlwKCkubG93ZXIoKQogICAgICAgICAgICBpZiBpc2luc3RhbmNlKHJhd19jb25maWRlbmNlLCBzdHIpCiAgICAgICAgICAgIGVsc2UgTm9uZQogICAgICAgICkKCiAgICAgICAgaWYgY29uZmlkZW5jZSBub3QgaW4gYWNjZXB0ZWRfY29uZmlkZW5jZToKICAgICAgICAgICAgY291bnRzWyJyZWplY3RlZF9jb25maWRlbmNlIl0gKz0gMQogICAgICAgICAgICBjb250aW51ZQoKICAgICAgICBsYXQgPSBob3RzcG90LmdldCgibGF0aXR1ZGUiKQogICAgICAgIGxvbiA9IGhvdHNwb3QuZ2V0KCJsb25naXR1ZGUiKQoKICAgICAgICBpZiAoCiAgICAgICAgICAgIG5vdCBfdmFsaWRfY29vcmRpbmF0ZShsYXQsIC05MCwgOTApCiAgICAgICAgICAgIG9yIG5vdCBfdmFsaWRfY29vcmRpbmF0ZShsb24sIC0xODAsIDE4MCkKICAgICAgICApOgogICAgICAgICAgICBjb3VudHNbInJlamVjdGVkX2ludmFsaWQiXSArPSAxCiAgICAgICAgICAgIGNvbnRpbnVlCgogICAgICAgIHRyeToKICAgICAgICAgICAgdGltZXN0YW1wKGhvdHNwb3QuZ2V0KCJ0aW1lc3RhbXBfdXRjIikpCiAgICAgICAgZXhjZXB0IChWYWx1ZUVycm9yLCBUeXBlRXJyb3IpOgogICAgICAgICAgICBjb3VudHNbInJlamVjdGVkX2ludmFsaWQiXSArPSAxCiAgICAgICAgICAgIGNvbnRpbnVlCgogICAgICAgIGZycCA9IGhvdHNwb3QuZ2V0KCJmcnBfbXciKQoKICAgICAgICBpZiBmcnAgaXMgbm90IE5vbmUgYW5kICgKICAgICAgICAgICAgdHlwZShmcnApIG5vdCBpbiAoaW50LCBmbG9hdCkKICAgICAgICAgICAgb3Igbm90IG1hdGguaXNmaW5pdGUoZnJwKQogICAgICAgICAgICBvciBmcnAgPCAwCiAgICAgICAgKToKICAgICAgICAgICAgY291bnRzWyJyZWplY3RlZF9pbnZhbGlkIl0gKz0gMQogICAgICAgICAgICBjb250aW51ZQoKICAgICAgICBjYW5kaWRhdGVzLmFwcGVuZChob3RzcG90LmNvcHkoKSkKICAgICAgICBjb3VudHNbImFjY2VwdGVkIl0gKz0gMQoKICAgIGNhbmRpZGF0ZXMuc29ydCgKICAgICAgICBrZXk9bGFtYmRhIHJvdzogKAogICAgICAgICAgICByb3dbInRpbWVzdGFtcF91dGMiXSwKICAgICAgICAgICAgcm93WyJob3RzcG90X2lkIl0KICAgICAgICApCiAgICApCgogICAgcmV0dXJuIGNhbmRpZGF0ZXMsIGNvdW50cwoKCiMgNC4gS2llbSB0cmEgaGFpIGhvdHNwb3QgY28gbGEgaGFuZyB4b20ga2hvbmcKZGVmIGFyZV9maXJlX25laWdoYm9ycyhmaXJzdCwgc2Vjb25kLCBjb25maWcpOgogICAgIiIiVHdvIGRpc3RpbmN0IGhvdHNwb3RzIGFyZSBuZWlnaGJvcnMgaWYgQk9USCBsaW1pdHMgYXJlIG1ldC4iIiIKCiAgICBpZiBmaXJzdFsiaG90c3BvdF9pZCJdID09IHNlY29uZFsiaG90c3BvdF9pZCJdOgogICAgICAgIHJldHVybiBGYWxzZQoKICAgIHJ1bGVzID0gY29uZmlnWyJhbGdvcml0aG1zIl1bImZpcmUiXQoKICAgIGRpc3RhbmNlX2ttID0gaGF2ZXJzaW5lX2Rpc3RhbmNlX2ttKAogICAgICAgIGZpcnN0WyJsYXRpdHVkZSJdLAogICAgICAgIGZpcnN0WyJsb25naXR1ZGUiXSwKICAgICAgICBzZWNvbmRbImxhdGl0dWRlIl0sCiAgICAgICAgc2Vjb25kWyJsb25naXR1ZGUiXSwKICAgICkKCiAgICB0aW1lX2RpZmZlcmVuY2UgPSBhYnMoCiAgICAgICAgdGltZXN0YW1wKGZpcnN0WyJ0aW1lc3RhbXBfdXRjIl0pCiAgICAgICAgLSB0aW1lc3RhbXAoc2Vjb25kWyJ0aW1lc3RhbXBfdXRjIl0pCiAgICApCgogICAgcmV0dXJuICgKICAgICAgICBkaXN0YW5jZV9rbSA8PSBydWxlc1sic3BhdGlhbF9yYWRpdXNfa20iXQogICAgICAgIGFuZCB0aW1lX2RpZmZlcmVuY2UgPD0gdGltZWRlbHRhKAogICAgICAgICAgICBob3Vycz1ydWxlc1sidGVtcG9yYWxfcmFkaXVzX2hvdXJzIl0KICAgICAgICApCiAgICApCgoKIyA1LiBHT00gSE9UU1BPVCBUSEFOSCBDVU0gQkFORyBTVC1EQlNDQU4KZGVmIGNsdXN0ZXJfZmlyZV9jYW5kaWRhdGVzKGNhbmRpZGF0ZXMsIGNvbmZpZyk6CiAgICAiIiJDbHVzdGVyIGVsaWdpYmxlIGhvdHNwb3RzIHVzaW5nIFNULURCU0NBTiBNVlAgdjEuCgogICAgbWluX3NhbXBsZXMgaW5jbHVkZXMgdGhlIGhvdHNwb3QgaXRzZWxmLgogICAgTm9pc2UgcG9pbnRzIGFyZSBub3QgcmV0dXJuZWQgYXMgY2x1c3RlcnMuCiAgICAiIiIKCiAgICBydWxlcyA9IGNvbmZpZ1siYWxnb3JpdGhtcyJdWyJmaXJlIl0KCiAgICBpZiBydWxlc1siYWxnb3JpdGhtIl0gIT0gInN0X2Ric2Nhbl92MSI6CiAgICAgICAgcmFpc2UgVmFsdWVFcnJvcigiVW5zdXBwb3J0ZWQgZmlyZSBjbHVzdGVyaW5nIGFsZ29yaXRobSIpCgogICAgbWluX3NhbXBsZXMgPSBydWxlc1sibWluX3NhbXBsZXMiXQoKICAgIGlmIHR5cGUobWluX3NhbXBsZXMpIGlzIG5vdCBpbnQgb3IgbWluX3NhbXBsZXMgPCAyOgogICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoImZpcmUubWluX3NhbXBsZXMgbXVzdCBiZSBhbiBpbnRlZ2VyID49IDIiKQoKICAgICMgQS4gU2FwIHhlcCBkZSBrZXQgcXVhIG9uIGRpbmgKICAgIG9yZGVyZWQgPSBzb3J0ZWQoCiAgICAgICAgY2FuZGlkYXRlcywKICAgICAgICBrZXk9bGFtYmRhIGl0ZW06ICgKICAgICAgICAgICAgdGltZXN0YW1wKGl0ZW1bInRpbWVzdGFtcF91dGMiXSksCiAgICAgICAgICAgIGl0ZW1bImhvdHNwb3RfaWQiXQogICAgICAgICkKICAgICkKCiAgICAjIEIuIEtpZW0gdHJhIElEIHZhIHRvYSBkbwogICAgc2Vlbl9pZHMgPSBzZXQoKQoKICAgIGZvciBpdGVtIGluIG9yZGVyZWQ6CiAgICAgICAgaG90c3BvdF9pZCA9IGl0ZW1bImhvdHNwb3RfaWQiXQoKICAgICAgICBpZiBub3QgaXNpbnN0YW5jZShob3RzcG90X2lkLCBzdHIpIG9yIG5vdCBob3RzcG90X2lkLnN0cmlwKCk6CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoIk1pc3NpbmcgaG90c3BvdF9pZCIpCgogICAgICAgIGlmIGhvdHNwb3RfaWQgaW4gc2Vlbl9pZHM6CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoZiJEdXBsaWNhdGUgaG90c3BvdF9pZDoge2hvdHNwb3RfaWR9IikKCiAgICAgICAgc2Vlbl9pZHMuYWRkKGhvdHNwb3RfaWQpCgogICAgICAgIGlmICgKICAgICAgICAgICAgbm90IF92YWxpZF9jb29yZGluYXRlKGl0ZW1bImxhdGl0dWRlIl0sIC05MCwgOTApCiAgICAgICAgICAgIG9yIG5vdCBfdmFsaWRfY29vcmRpbmF0ZShpdGVtWyJsb25naXR1ZGUiXSwgLTE4MCwgMTgwKQogICAgICAgICk6CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoZiJJbnZhbGlkIGNvb3JkaW5hdGVzOiB7aG90c3BvdF9pZH0iKQoKICAgICMgQy4gVGltIGhhbmcgeG9tIGN1YSB0dW5nIGhvdHNwb3QKICAgIG5laWdoYm9ycyA9IFtbXSBmb3IgXyBpbiBvcmRlcmVkXQoKICAgICMgQ29uc2VydmF0aXZlIENhcnRlc2lhbiBncmlkIG9uIHRoZSB1bml0IHNwaGVyZS4gRXZlcnkgcGFpciB3aXRoaW4gdGhlCiAgICAjIGdyZWF0LWNpcmNsZSByYWRpdXMgaGFzIGNvb3JkaW5hdGUgZGlmZmVyZW5jZXMgPD0gY2hvcmQgbGVuZ3RoLiBBIGNlbGwKICAgICMgdHdpY2UgdGhhdCB3aWRlICh3aXRoIGEgZmxvYXRpbmctcG9pbnQgbWFyZ2luKSBjYW5ub3QgbWlzcyBhIG5laWdoYm9yLgogICAgIyBUaGUgb3JpZ2luYWwgZXhhY3QgcHJlZGljYXRlIHJlbWFpbnMgYXV0aG9yaXRhdGl2ZSwgaW5jbHVkaW5nIHRpbWUuCiAgICByYWRpdXMgPSBydWxlc1sic3BhdGlhbF9yYWRpdXNfa20iXQogICAgaWYgMCA8IHJhZGl1cyA8IG1hdGgucGkgKiBFQVJUSF9SQURJVVNfS006CiAgICAgICAgd2lkdGggPSBtYXgoMiAqICgyICogbWF0aC5zaW4ocmFkaXVzIC8gKDIgKiBFQVJUSF9SQURJVVNfS00pKSksIDFlLTEyKQogICAgICAgIGNlbGxzID0ge30KICAgICAgICBmb3IgaSwgaXRlbSBpbiBlbnVtZXJhdGUob3JkZXJlZCk6CiAgICAgICAgICAgIGxhdCwgbG9uID0gbWFwKG1hdGgucmFkaWFucywgKGl0ZW1bImxhdGl0dWRlIl0sIGl0ZW1bImxvbmdpdHVkZSJdKSkKICAgICAgICAgICAgeHl6ID0gKG1hdGguY29zKGxhdCkqbWF0aC5jb3MobG9uKSwgbWF0aC5jb3MobGF0KSptYXRoLnNpbihsb24pLCBtYXRoLnNpbihsYXQpKQogICAgICAgICAgICBjZWxsID0gdHVwbGUobWF0aC5mbG9vcih2IC8gd2lkdGgpIGZvciB2IGluIHh5eikKICAgICAgICAgICAgZm9yIGR4IGluICgtMSwgMCwgMSk6CiAgICAgICAgICAgICAgICBmb3IgZHkgaW4gKC0xLCAwLCAxKToKICAgICAgICAgICAgICAgICAgICBmb3IgZHogaW4gKC0xLCAwLCAxKToKICAgICAgICAgICAgICAgICAgICAgICAgZm9yIGogaW4gY2VsbHMuZ2V0KChjZWxsWzBdK2R4LCBjZWxsWzFdK2R5LCBjZWxsWzJdK2R6KSwgKCkpOgogICAgICAgICAgICAgICAgICAgICAgICAgICAgaWYgYXJlX2ZpcmVfbmVpZ2hib3JzKG9yZGVyZWRbal0sIGl0ZW0sIGNvbmZpZyk6CiAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgbmVpZ2hib3JzW2pdLmFwcGVuZChpKQogICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgIG5laWdoYm9yc1tpXS5hcHBlbmQoaikKICAgICAgICAgICAgY2VsbHMuc2V0ZGVmYXVsdChjZWxsLCBbXSkuYXBwZW5kKGkpCiAgICAgICAgIyBQcmVzZXJ2ZSB0aGUgb3JpZ2luYWwgYWRqYWNlbmN5IG9yZGVyLCBpbmNsdWRpbmcgYm9yZGVyIGFzc2lnbm1lbnQuCiAgICAgICAgZm9yIG5lYXJieSBpbiBuZWlnaGJvcnM6CiAgICAgICAgICAgIG5lYXJieS5zb3J0KCkKICAgIGVsc2U6CiAgICAgICAgIyBQcmVzZXJ2ZSB0aGUgb3JpZ2luYWwgYmVoYXZpb3IgZm9yIHVudXN1YWwgcmFkaXVzIHZhbHVlcy4KICAgICAgICBmb3IgaSBpbiByYW5nZShsZW4ob3JkZXJlZCkpOgogICAgICAgICAgICBmb3IgaiBpbiByYW5nZShpICsgMSwgbGVuKG9yZGVyZWQpKToKICAgICAgICAgICAgICAgIGlmIGFyZV9maXJlX25laWdoYm9ycyhvcmRlcmVkW2ldLCBvcmRlcmVkW2pdLCBjb25maWcpOgogICAgICAgICAgICAgICAgICAgIG5laWdoYm9yc1tpXS5hcHBlbmQoaikKICAgICAgICAgICAgICAgICAgICBuZWlnaGJvcnNbal0uYXBwZW5kKGkpCgogICAgIyBELiBYYWMgZGluaCBjb3JlIHBvaW50cwogICAgIyArMSB2aSBtaW5fc2FtcGxlcyB0aW5oIGNhIGNoaW5oIGhvdHNwb3QKICAgIGNvcmVfaW5kZXhlcyA9IHsKICAgICAgICBpbmRleAogICAgICAgIGZvciBpbmRleCwgbmVhcmJ5IGluIGVudW1lcmF0ZShuZWlnaGJvcnMpCiAgICAgICAgaWYgbGVuKG5lYXJieSkgKyAxID49IG1pbl9zYW1wbGVzCiAgICB9CgogICAgY2x1c3RlcnMgPSBbXQogICAgZXhwYW5kZWRfY29yZXMgPSBzZXQoKQogICAgYXNzaWduZWQgPSBzZXQoKQoKICAgICMgRS4gRHV5ZXQgdHVuZyBkaWVtIGxvaSBkZSBiYXQgZGF1IGN1bQogICAgZm9yIHNlZWQgaW4gcmFuZ2UobGVuKG9yZGVyZWQpKToKCiAgICAgICAgaWYgc2VlZCBub3QgaW4gY29yZV9pbmRleGVzOgogICAgICAgICAgICBjb250aW51ZQoKICAgICAgICBpZiBzZWVkIGluIGV4cGFuZGVkX2NvcmVzOgogICAgICAgICAgICBjb250aW51ZQoKICAgICAgICBxdWV1ZSA9IGRlcXVlKFtzZWVkXSkKICAgICAgICBleHBhbmRlZF9jb3Jlcy5hZGQoc2VlZCkKCiAgICAgICAgY3VycmVudF9jbHVzdGVyID0gc2V0KCkKCiAgICAgICAgIyBGLiBNbyByb25nIGN1bSBxdWEgY2FjIGNvcmUgcG9pbnQKICAgICAgICB3aGlsZSBxdWV1ZToKICAgICAgICAgICAgaW5kZXggPSBxdWV1ZS5wb3BsZWZ0KCkKCiAgICAgICAgICAgIGlmIGluZGV4IG5vdCBpbiBhc3NpZ25lZDoKICAgICAgICAgICAgICAgIGFzc2lnbmVkLmFkZChpbmRleCkKICAgICAgICAgICAgICAgIGN1cnJlbnRfY2x1c3Rlci5hZGQoaW5kZXgpCgogICAgICAgICAgICBmb3IgbmVpZ2hib3IgaW4gbmVpZ2hib3JzW2luZGV4XToKCiAgICAgICAgICAgICAgICAjIFRoZW0gZGllbSBoYW5nIHhvbSBjaHVhIHRodW9jIGN1bSBuYW8KICAgICAgICAgICAgICAgIGlmIG5laWdoYm9yIG5vdCBpbiBhc3NpZ25lZDoKICAgICAgICAgICAgICAgICAgICBhc3NpZ25lZC5hZGQobmVpZ2hib3IpCiAgICAgICAgICAgICAgICAgICAgY3VycmVudF9jbHVzdGVyLmFkZChuZWlnaGJvcikKCiAgICAgICAgICAgICAgICAjIENoaSBjb3JlIHBvaW50IG1vaSBtbyByb25nIGN1bSB0aWVwCiAgICAgICAgICAgICAgICBpZiAoCiAgICAgICAgICAgICAgICAgICAgbmVpZ2hib3IgaW4gY29yZV9pbmRleGVzCiAgICAgICAgICAgICAgICAgICAgYW5kIG5laWdoYm9yIG5vdCBpbiBleHBhbmRlZF9jb3JlcwogICAgICAgICAgICAgICAgKToKICAgICAgICAgICAgICAgICAgICBleHBhbmRlZF9jb3Jlcy5hZGQobmVpZ2hib3IpCiAgICAgICAgICAgICAgICAgICAgcXVldWUuYXBwZW5kKG5laWdoYm9yKQoKICAgICAgICAjIEcuIEx1dSBjdW0gdnVhIHRpbSBkdW9jCiAgICAgICAgY2x1c3RlciA9IFsKICAgICAgICAgICAgb3JkZXJlZFtpbmRleF0KICAgICAgICAgICAgZm9yIGluZGV4IGluIHNvcnRlZChjdXJyZW50X2NsdXN0ZXIpCiAgICAgICAgXQoKICAgICAgICBjbHVzdGVycy5hcHBlbmQoY2x1c3RlcikKCiAgICByZXR1cm4gY2x1c3RlcnMK'))
    (work/'tests/test_n07_fast_runtime.py').write_bytes(base64.b64decode('aW1wb3J0IGNvcHksIGltcG9ydGxpYi51dGlsLCBtYXRoLCByYW5kb20sIHRpbWUKZnJvbSBwYXRobGliIGltcG9ydCBQYXRoCmltcG9ydCBweXRlc3QKZnJvbSBzcmMuZXZlbnRzLmZpcmVfZGV0ZWN0aW9uIGltcG9ydCBjbHVzdGVyX2ZpcmVfY2FuZGlkYXRlcywgRUFSVEhfUkFESVVTX0tNCmZyb20gc3JjLmNvbW1vbi52YWxpZGF0aW9uIGltcG9ydCB2YWxpZGF0ZV9jb25maWcsIHJlYWRfanNvbgpmcm9tIHNjcmlwdHMuYnVsayBpbXBvcnQgbjA3X2ZpcmVfZXZlbnRfcHJldmlldyBhcyBwcmV2aWV3ClJPT1Q9UGF0aChfX2ZpbGVfXykucmVzb2x2ZSgpLnBhcmVudHNbMV0Kc3BlYz1pbXBvcnRsaWIudXRpbC5zcGVjX2Zyb21fZmlsZV9sb2NhdGlvbignbGVnYWN5X2ZpcmUnLCBST09ULydsZWdhY3lfZmlyZV9kZXRlY3Rpb24ucHknKQpsZWdhY3k9aW1wb3J0bGliLnV0aWwubW9kdWxlX2Zyb21fc3BlYyhzcGVjKTsgc3BlYy5sb2FkZXIuZXhlY19tb2R1bGUobGVnYWN5KQoKZGVmIGNvbmZpZygpOiByZXR1cm4gdmFsaWRhdGVfY29uZmlnKFJPT1QvJ2NvbmZpZ3MvcHJvamVjdC55YW1sJykKZGVmIHJvd3MobixzZWVkPTIwMjUpOgogICAgcj1yYW5kb20uUmFuZG9tKHNlZWQpOyBjZW50ZXJzPVsoci51bmlmb3JtKDgsMjMpLHIudW5pZm9ybSgxMDIsMTEwKSkgZm9yIF8gaW4gcmFuZ2UobWF4KDEsbi8vNCkpXQogICAgcmV0dXJuIFtkaWN0KGhvdHNwb3RfaWQ9c3RyKGkpLCBsYXRpdHVkZT1jZW50ZXJzW2kvLzQlbGVuKGNlbnRlcnMpXVswXStyLnVuaWZvcm0oLS4wNCwuMDQpLCBsb25naXR1ZGU9Y2VudGVyc1tpLy80JWxlbihjZW50ZXJzKV1bMV0rci51bmlmb3JtKC0uMDQsLjA0KSx0aW1lc3RhbXBfdXRjPWYnMjAyNS0wMy17MjUraSUyOjAyfVR7aSUyNDowMn06MDA6MDBaJykgZm9yIGkgaW4gcmFuZ2UobildCgpAcHl0ZXN0Lm1hcmsucGFyYW1ldHJpemUoJ21pbmltdW0nLFsyLDMsNV0pCmRlZiB0ZXN0X3JhbmRvbV9leGFjdChtaW5pbXVtKToKICAgIGNmZz1jb25maWcoKTsgY2ZnWydhbGdvcml0aG1zJ11bJ2ZpcmUnXVsnbWluX3NhbXBsZXMnXT1taW5pbXVtCiAgICBkYXRhPXJvd3MoMjQwKTsgYXNzZXJ0IGNsdXN0ZXJfZmlyZV9jYW5kaWRhdGVzKGRhdGFbOjotMV0sY2ZnKT09bGVnYWN5LmNsdXN0ZXJfZmlyZV9jYW5kaWRhdGVzKGRhdGEsY2ZnKQoKQHB5dGVzdC5tYXJrLnBhcmFtZXRyaXplKCdsYXQsbG9uJyxbKDAsMCksKDg5Ljk5LDE3OS45OSksKC04OS45OSwtMTc5Ljk5KSwoMCwxNzkuOTkpXSkKZGVmIHRlc3RfYm91bmRhcnkobGF0LGxvbik6CiAgICBjZmc9Y29uZmlnKCk7IGRhdGE9cm93cygxMikKICAgIGZvciBpLHJvdyBpbiBlbnVtZXJhdGUoZGF0YSk6CiAgICAgICAgcm93LnVwZGF0ZShsYXRpdHVkZT1tYXgoLTkwLG1pbig5MCxsYXQrKGklMy0xKSouMDEpKSxsb25naXR1ZGU9KGxvbitpKi4wMTIrMTgwKSUzNjAtMTgwLHRpbWVzdGFtcF91dGM9JzIwMjUtMDMtMjVUMDA6MDA6MDBaJykKICAgIGFzc2VydCBjbHVzdGVyX2ZpcmVfY2FuZGlkYXRlcyhkYXRhLGNmZyk9PWxlZ2FjeS5jbHVzdGVyX2ZpcmVfY2FuZGlkYXRlcyhkYXRhLGNmZykKCmRlZiB0ZXN0X3JhZGl1c19ib3VuZGFyeSgpOgogICAgY2ZnPWNvbmZpZygpOyBkYXRhPXJvd3MoMyk7IGQ9bWF0aC5kZWdyZWVzKDUvRUFSVEhfUkFESVVTX0tNKQogICAgZm9yIGksciBpbiBlbnVtZXJhdGUoZGF0YSk6IHIudXBkYXRlKGxhdGl0dWRlPTAsbG9uZ2l0dWRlPVswLGQqKDEtMWUtMTApLGQqKDErMWUtMTApXVtpXSx0aW1lc3RhbXBfdXRjPScyMDI1LTAzLTI1VDAwOjAwOjAwWicpCiAgICBhc3NlcnQgY2x1c3Rlcl9maXJlX2NhbmRpZGF0ZXMoZGF0YSxjZmcpPT1sZWdhY3kuY2x1c3Rlcl9maXJlX2NhbmRpZGF0ZXMoZGF0YSxjZmcpCgpkZWYgdGVzdF9mdWxsX2V2ZW50X3BheWxvYWQobW9ua2V5cGF0Y2gpOgogICAgY2ZnPWNvbmZpZygpOyByZWdpc3RyeT1yZWFkX2pzb24oUk9PVC8nY29udHJhY3RzL3NjaGVtYXMvdGFibGVfY29udHJhY3RzLmpzb24nKTsgZGF0YT1yZWFkX2pzb24oUk9PVC8nZml4dHVyZXMvY3VyYXRlZC9maXJlX2hvdHNwb3RzX2NvbnRleHQuanNvbicpCiAgICBmcm9tIGRhdGV0aW1lIGltcG9ydCBkYXRlCiAgICBhPXByZXZpZXcuYnVpbGRfcHJldmlldyhkYXRhLGNmZyxkYXRlKDIwMjQsMTEsMSkscmVnaXN0cnkse30pCiAgICBtb25rZXlwYXRjaC5zZXRhdHRyKHByZXZpZXcsJ2NsdXN0ZXJfZmlyZV9jYW5kaWRhdGVzJyxsZWdhY3kuY2x1c3Rlcl9maXJlX2NhbmRpZGF0ZXMpCiAgICBhc3NlcnQgYT09cHJldmlldy5idWlsZF9wcmV2aWV3KGRhdGEsY2ZnLGRhdGUoMjAyNCwxMSwxKSxyZWdpc3RyeSx7fSkKCmRlZiB0ZXN0X2xhcmdlX2lucHV0X3JlcGxheSgpOgogICAgY2ZnPWNvbmZpZygpOyBkYXRhPXJvd3MoNTQzNCkKICAgIGE9Y2x1c3Rlcl9maXJlX2NhbmRpZGF0ZXMoZGF0YSxjZmcpOyBiPWNsdXN0ZXJfZmlyZV9jYW5kaWRhdGVzKGRhdGFbOjotMV0sY2ZnKQogICAgYXNzZXJ0IGE9PWIKICAgIGlkcz1bclsnaG90c3BvdF9pZCddIGZvciBjIGluIGEgZm9yIHIgaW4gY107IGFzc2VydCBsZW4oaWRzKT09bGVuKHNldChpZHMpKSBhbmQgbGVuKGlkcyk+MAoKZGVmIHRlc3RfYm91bmRlZF9jYXAoKToKICAgIGFzc2VydCBjb25maWcoKVsnZXZlbnRfcnVudGltZSddPT17J21heF9yb3dzX3Blcl90YWJsZSc6MTAwMDAwLCdtYXhfZmlyZV9jYW5kaWRhdGVzJzoxMDAwMH0K'))
    assert sha(work/fire)==fast_hash and sha(work/config)==fast_cfg_hash
    (work/manifest).write_text(json.dumps(inventory(work),sort_keys=True,indent=2),encoding='utf-8')
    work.rename(dest)
print('FAST_RUNTIME_CREATED')

'@ | & $python - $repo $runtime
if ($LASTEXITCODE -ne 0) { throw 'Runtime preparation failed' }
New-Item -ItemType Directory -Force -Path $reports | Out-Null
Set-Location $runtime
Write-Host '=== REGRESSION ==='
& $python -m pytest -q tests/test_n07_fast_runtime.py tests/test_fire_clustering.py tests/test_fire_detection.py tests/test_fire_event_builder.py tests/test_n07_fire_event_preview.py tests/test_n07_preview_archive.py tests/test_n07_backfill_inventory.py
if ($LASTEXITCODE -ne 0) { throw 'Fast runtime regression failed' }
$dockerArgs = @(
    'run','--rm','--pull=never','--network','none','--hostname','n07-preview','--add-host','n07-preview:127.0.0.1',
    '--env','SPARK_LOCAL_IP=127.0.0.1','--env','PYTHONPATH=/n07','--env','PYTHONDONTWRITEBYTECODE=1',
    '--workdir','/n07',
    '--mount',"type=bind,source=$runtime,target=/n07,readonly",
    '--mount',"type=bind,source=$pilot,target=/pilot.json,readonly",
    '--mount',"type=bind,source=$metadata,target=/metadata.zip,readonly",
    '--mount',"type=bind,source=$inventory,target=/inventory.csv,readonly",
    '--mount',"type=bind,source=$cache,target=/cache,readonly",
    '--mount',"type=bind,source=$archive,target=/archive",
    '--mount',"type=bind,source=$reports,target=/reports",
    '--entrypoint','python'
)
function Read-Catalog([string]$start,[string]$end) {
    $lines = docker @dockerArgs $image -m scripts.bulk.n07_preview_archive --db /archive/n07-isolated-preview.sqlite3 catalog --start $start --end $end
    if ($LASTEXITCODE -ne 0) { throw 'Catalog failed' }
    $result = ($lines -join "`n") | ConvertFrom-Json
    if ($result.status -ne 'PASS' -or $result.processing_authorized -ne $false -or $result.publish_authorized -ne $false) { throw 'Unexpected catalog status' }
    return $result
}
$baseline = Read-Catalog '2024-11-17' '2025-03-24'
if ($baseline.processed_days -ne 128 -or $baseline.daily_event_records -ne 32623) { throw 'Accepted baseline differs' }
Write-Host 'BASELINE_PASS: 128 days / 32623 records'
Write-Host '=== REAL-DATA PARITY WITHOUT SPARK ==='
$parity = @'
from pathlib import Path
from datetime import date
import json
from scripts.bulk.n07_fire_event_preview import build_preview
from src.common.validation import validate_config, read_json
p=json.loads(Path('/pilot.json').read_bytes())['event_preview']
cfg=validate_config(Path('/n07/configs/project.yaml'))
registry=read_json(Path('/n07/contracts/schemas/table_contracts.json'))
q=build_preview(p['curated_evidence_rows'],cfg,date.fromisoformat(p['day_utc']),registry,p['provenance'])
if q!=p or len(q['events'])!=55: raise SystemExit('REAL_PARITY_FAILED')
print('REAL_55_EVENT_PARITY_PASS')
'@
# -i is needed for stdin; insert it directly after run.
$parityArgs = @('run','-i') + $dockerArgs[1..($dockerArgs.Count-1)]
$parity | docker @parityArgs $image -
if ($LASTEXITCODE -ne 0) { throw 'Real-data parity failed; archive untouched' }
for ($month=$StartMonth; $month -le $EndMonth; $month++) {
    $first=[datetime]::new(2025,$month,1); $last=$first.AddMonths(1).AddDays(-1)
    $start=$first.ToString('yyyy-MM-dd'); $end=$last.ToString('yyyy-MM-dd')
    $expected=[datetime]::DaysInMonth(2025,$month)
    $before=Read-Catalog $start $end
    if ($before.processed_days -eq $expected) { Write-Host "SKIPPED_MONTH $start"; continue }
    if ($month -ne 3) {
        # Stage from the original Windows repo to use existing private HF auth.
        Push-Location $repo
        try {
            & $python -m scripts.bulk.n07_backfill_inventory stage --inventory $inventory --metadata $metadata --cache $cache --start $start --end $end
            if ($LASTEXITCODE -ne 0) { throw "Staging failed: $start" }
        } finally { Pop-Location }
    }
    $cursor=$first
    if ($month -eq 3) { $cursor=[datetime]::new(2025,3,25) }
    for (; $cursor -le $last; $cursor=$cursor.AddDays(8)) {
        $until=$cursor.AddDays(7); if ($until -gt $last) { $until=$last }
        $a=$cursor.ToString('yyyy-MM-dd'); $b=$until.ToString('yyyy-MM-dd')
        Write-Host "=== FAST BATCH $a to $b ==="
        docker @dockerArgs $image -m scripts.bulk.n07_backfill_inventory run --inventory /inventory.csv --metadata /metadata.zip --cache /cache --db /archive/n07-isolated-preview.sqlite3 --reports /reports --start $a --end $b
        if ($LASTEXITCODE -ne 0) { throw "Fast batch blocked: $a to $b. Existing commits preserved." }
    }
    $after=Read-Catalog $start $end
    if ($after.processed_days -ne $expected) { throw "Incomplete month: $start" }
    Write-Host "MONTH_PASS $start : $($after.processed_days) days / $($after.daily_event_records) records"
}
$baselineAfter=Read-Catalog '2024-11-17' '2025-03-24'
if (($baseline | ConvertTo-Json -Depth 12 -Compress) -ne ($baselineAfter | ConvertTo-Json -Depth 12 -Compress)) { throw 'Accepted baseline changed' }
$all=Read-Catalog '2024-11-17' '2025-12-31'
$result=[ordered]@{status='FAST_SELECTED_MONTHS_PASS';processed_days=$all.processed_days;daily_event_records=$all.daily_event_records;baseline_128_unchanged=$true;runtime='N07-fast-runtime-v1';max_fire_candidates=10000;processing_authorized=$false;publish_authorized=$false;aq_status='NOT_EVALUATED';semantics='INDEPENDENT_UTC_DAY_NO_CROSS_DAY_RECONCILIATION'}
$path=Join-Path $reports ('N07-fast-summary-'+(Get-Date -Format 'yyyyMMdd-HHmmss')+'.json')
$result | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $path -Encoding UTF8
$result | ConvertTo-Json -Depth 8
Write-Host "Summary: $path"
