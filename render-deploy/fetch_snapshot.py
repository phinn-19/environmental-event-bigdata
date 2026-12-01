"""Fetch a pinned PRIVATE dataset artifact at build time; never publish to the lake."""
import os,re,json,hashlib,zipfile,shutil
from pathlib import Path
from export_snapshot import sha, DB, DB_SHA, AUDIT_SHA

def extract_verified(path,dest,expected):
    if sha(path)!=expected:raise ValueError('Bundle SHA256 mismatch')
    names={DB,'audit.json','operational.json','aq.json','manifest.json'}
    dest.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(path) as z:
        if len(z.namelist())!=5 or set(z.namelist())!=names:raise ValueError('Unexpected bundle entries')
        for n in names:
            if z.getinfo(n).file_size>2_000_000_000:raise ValueError('Oversized snapshot')
            with z.open(n) as f,(dest/n).open('wb') as w:shutil.copyfileobj(f,w)
    m=json.loads((dest/'manifest.json').read_bytes())
    if set(m['files'])!=names-{'manifest.json'} or any(sha(dest/n)!=h for n,h in m['files'].items()):raise ValueError('Inner checksum mismatch')
    if sha(dest/DB)!=DB_SHA or sha(dest/'audit.json')!=AUDIT_SHA:raise ValueError('Wrong final N07 data lock')

def main():
    from huggingface_hub import HfApi,hf_hub_download
    repo=os.environ['N07_HF_REPO']; rev=os.environ['N07_HF_REVISION']; token=os.environ['HF_TOKEN']; digest=os.environ['N07_SNAPSHOT_SHA256']
    if not re.fullmatch('[0-9a-f]{40}',rev) or not re.fullmatch('[0-9a-f]{64}',digest):raise ValueError('Pin commit and bundle checksum')
    api=HfApi(token=token)
    if not api.repo_info(repo_id=repo,repo_type='dataset',revision=rev).private:raise ValueError('Dataset must remain private')
    f=hf_hub_download(repo_id=repo,repo_type='dataset',revision=rev,filename='N07-render-snapshot.zip',token=token)
    extract_verified(Path(f),Path(__file__).resolve().parent/'snapshot',digest)
    print('RENDER_DATA_LOCK_VERIFIED')
if __name__=='__main__':main()
