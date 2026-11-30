"""Only committed source enters a release; runtime and secrets cannot be included."""
import hashlib,json,pathlib,subprocess
root=pathlib.Path(__file__).resolve().parents[1]
version=(root/'VERSION').read_text().strip()
out=root/'dist';out.mkdir(exist_ok=True)
source=out/f'jianwei-media-{version}-source.tar.gz'
subprocess.run(['git','archive','--format=tar.gz','--prefix=source/','-o',str(source),'HEAD'],cwd=root,check=True)
(out/'release.json').write_text(json.dumps({'version':version,'schema':1,'commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=root,text=True).strip(),'repository':'czy-code-923/jianwei-media-orchestrator'},indent=2))
(out/'SHA256SUMS').write_text('\n'.join(hashlib.file_digest(p.open('rb'),'sha256').hexdigest()+'  '+p.name for p in sorted(out.iterdir()) if p.is_file() and p.name!='SHA256SUMS')+'\n')
