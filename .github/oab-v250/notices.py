"""Collect actual notices from the native locked normal/build graph, including proc macros.
No external license templates, host profiles, arbitrary project files or binaries are input.
"""
import argparse, collections, hashlib, io, json, os, pathlib, re, subprocess, tarfile, tomllib
from pathlib import Path, PurePosixPath

T = 'x86_64-pc-windows-msvc'
RUNE = '2b2a6ba3bdb2e97d8cb89748b3139467c7a58e9b'
VERSION = '2.5.0'
HERE = Path(__file__).resolve().parent
def must(cond, msg):
    if not cond:
        raise RuntimeError(msg)
def run(*args, **kwargs):
    return subprocess.check_output([str(a) for a in args], **kwargs)
def sha(b): return hashlib.sha256(b).hexdigest()
def jbytes(o): return (json.dumps(o, sort_keys=True, ensure_ascii=False, indent=2)+'\n').encode()
def safe(p):
    parts = PurePosixPath(p).parts
    must(parts and not any(s in ('','.','..','/') or ':' in s or '\\' in s for s in parts), f'bad path: {p}')
    return p

def schema(root):
    """The database schema of the product being packaged, read from its source."""
    source=(Path(root)/'backend/crates/oab-store/src/migration.rs').read_text(encoding='utf8')
    found=re.findall(r'(?m)^pub const SCHEMA_VERSION: u32 = (\d+);$',source)
    must(len(found)==1,'no unique SCHEMA_VERSION in the product source')
    return int(found[0])

def collect(root):
    graph = {}; locks = {}; home=Path(os.environ.get('CARGO_HOME') or Path.home()/'.cargo')
    must(home.is_absolute(), 'CARGO_HOME must be absolute')
    for component in ['backend','frontend']:
        manifest=root/component/'Cargo.toml'
        lock=tomllib.loads((manifest.parent/'Cargo.lock').read_text(encoding='utf8'))['package']
        raw=run('cargo','tree','--locked','--offline','--manifest-path',manifest,'--workspace','--target',T,
                '--edges','normal,build','--prefix','none','--format','{p}',cwd=root).decode()
        for row in raw.splitlines():
            if not row.strip():continue
            m=re.fullmatch(r'([\w-]+) v([^\s]+)(?: .*)?',row);must(m, 'unknown cargo tree row: '+row)
            name,version=m.groups()
            found=[x for x in lock if (x['name'],x['version'])==(name,version)]
            must(len(found)==1, f'ambiguous or missing lock entry {name}@{version}')
            x=found[0]; key=name,version,x.get('source','workspace')
            with_sum=x.get('checksum')
            must(key not in locks or locks[key]==with_sum,'mismatched workspace checksums')
            locks[key]=with_sum;graph.setdefault(key,set()).add(component)
    supplements=json.loads((HERE/'supplements.json').read_bytes())
    expected={safe(r['path']):r['sha256'] for r in supplements}
    must(len(supplements)==len(expected)==22,'incomplete supplement manifest')
    shared={}; inventories={'full':[],'backend-only':[]}; included={'full':set(),'backend-only':set()}
    gitdirs=list((home/'git/checkouts').glob('rune-*/*'))
    rs=[d for d in gitdirs if d.is_dir() and run('git','-C',d,'rev-parse','HEAD').decode().strip()==RUNE]
    must(len(rs)==1,'missing/ambiguous exact Rune checkout');rune=rs[0]
    rtree=run('git','-C',rune,'ls-tree','--full-tree','--name-only','-r',RUNE).decode().splitlines()
    def rblob(path):return run('git','-C',rune,'show',RUNE+':'+safe(path))
    def emit(names,entry,blob):
        entry=safe(entry);must(entry not in shared or shared[entry]==blob,'notice collision '+entry)
        shared[entry]=blob
        for mode in names:included[mode].add(entry)
    def isnotice(path):
        p=PurePosixPath(path);n=p.name.lower()
        return bool(re.match(r'^(licen[sc]es?|copying|copyrights?|notices?|third[_-]party[_-]notices?|authors)([._-].*|$)',n)
                    or any(s.lower() in ('licenses','licences') for s in p.parts[:-1]))
    rune_texts={}
    for path in expected:
        if path.startswith('rune/'):
            b=rblob(path[5:]); must(sha(b)==expected[path],path);rune_texts[path]=b
    must(len(rune_texts)==16,'Rune source evidence')
    for key,components in sorted(graph.items()):
        n,v,source=key;modes=['full']+(['backend-only'] if 'backend' in components else [])
        pkg=f'{n}-{v}'; paths=[]; declared=''
        if source.startswith('registry+'):
            must(source=='registry+https://github.com/rust-lang/crates.io-index','unreviewed registry '+source)
            paths4=list((home/'registry/cache').glob('*/'+pkg+'.crate'))
            matches=[p for p in paths4 if sha(p.read_bytes())==locks[key]]
            must(len(matches)>=1,'no authentic crate '+pkg)
            with tarfile.open(matches[0],'r:gz') as cr:
                manifest=tomllib.loads(cr.extractfile(pkg+'/Cargo.toml').read().decode())['package']
                must(manifest['name']==n and manifest['version']==v,'registry pkg mismatch')
                declared=manifest.get('license','');license_file=manifest.get('license-file','')
                root_license=False
                for member in cr:
                    if not member.isfile():continue
                    path=member.name.removeprefix(pkg+'/')
                    if not (isnotice(path) or path==license_file):continue
                    must(path!=member.name and member.size<=4*1024*1024,'oversize or unsafe notice '+path)
                    b=cr.extractfile(member).read()
                    dest='crates/'+pkg+'/'+safe(path)
                    if dest in expected:must(sha(b)==expected[dest],dest)
                    # Root project notices and declared license-file must have actual content.
                    if (path==license_file or ('/' not in path and re.match('(?i)^(licen[sc]e|copying)',path))) and len(b)>100:
                        root_license=True
                    emit(modes,dest,b);paths.append(dest)
                must(root_license, 'no full package-level license file: '+pkg)
        elif source.startswith('git+'):
            must(source.startswith('git+https://github.com/anomalyco/rune?rev='+RUNE+'#') and source.endswith('#'+RUNE),'unreviewed git source '+source)
            man=[]
            for loc in rtree:
                if (loc==f'crates/{n}/Cargo.toml' or (n=='rune-theme-opencode' and loc=='themes/opencode/Cargo.toml')):
                    man.append(loc)
            if len(man)!=1:
                # Names below themes and tools need not match directory basenames.
                if not hasattr(collect,'rman'):
                    collect.rman={}
                    for a in rtree:
                        if PurePosixPath(a).name=='Cargo.toml':
                            try: obj=tomllib.loads(rblob(a).decode()).get('package',{})
                            except tomllib.TOMLDecodeError: continue
                            if obj.get('name'): collect.rman.setdefault(obj['name'],[]).append(a)
                man=collect.rman.get(n,[])
            must(len(man)==1,n+' no unique Rune manifest')
            rm=tomllib.loads(rblob(man[0]).decode())['package'];must(rm['name']==n,n)
            licenseval=rm.get('license','')
            declared=(tomllib.loads(rblob('Cargo.toml').decode())['workspace']['package']['license']
                      if isinstance(licenseval,dict) and licenseval.get('workspace') else str(licenseval))
            must(bool(declared) or rm.get('license-file'),n+' lacks declared license')
            base=PurePosixPath(man[0]).parent.as_posix()+'/'
            for path in sorted(set(rune_texts)|{'rune/'+f for f in rtree if f.startswith(base) and isnotice(f[len(base):])}):
                b=rune_texts[path] if path in rune_texts else rblob(path[5:])
                emit(modes,path,b);paths.append(path)
        else:
            must(source=='workspace' and n.startswith('oab-') and v==VERSION,'unrecognized local code '+pkg)
            declared='MIT';paths=['../LICENSE']
        item={'name':n,'version':v,'source':source,'locked_crate_sha256':locks[key],'declared_license':declared,
              'components':sorted(components),'notice_files':sorted(paths)}
        for mode in modes: inventories[mode].append(item)
    must(all(p in shared and sha(shared[p])==s for p,s in expected.items()),'incomplete authentic supplemental coverage')
    for mode in inventories:
        must(inventories[mode] and included[mode],mode)
    return {m:{**{'notices/'+p:shared[p] for p in sorted(included[m])},
               'notices/inventory.json':jbytes({'target':T,'scope':'Cargo locked normal and build including proc macros; includes conservative third-party notices, not a dynamic linkage claim. The connectors are project files; no separate package-manager dependencies are distributed.',
                        'packages':inventories[m]})} for m in inventories}
if __name__=='__main__':
    data=collect(Path.cwd())
    print([(mode,len(v),len(json.loads(v['notices/inventory.json'])['packages'])) for mode,v in data.items()])
