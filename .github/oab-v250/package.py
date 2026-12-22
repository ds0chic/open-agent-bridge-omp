"""Build-only workflow: authentic tracked product bytes; no tag, publication or installer."""
import os, re, struct, sys, tempfile, tomllib, zipfile
from pathlib import Path
from notices import T,VERSION,collect,jbytes,must,run,safe,schema,sha
from smoke import check
NAME='open-agent-bridge-omp-v'+VERSION+'-windows-x86_64'
# SHA256 of sorted UTF-8 entry names separated by LF, incl. final LF, independently
# verified in exact v2.3.0 original full/back archives a26b50dc... and ea6e73a5...;
# v2.4.0 (7e17011a..., 68d4ea40...) has the same names.
LAYOUT={'full':'93f712f0751d3ff5f84f5dcd6c291647f6fd4f3ae3972746f35c8feac9d2f135',
        'backend-only':'481d1182c828bfb807a84616f8a7f7a00df57f8c7334d935e56ebd7f64304391'}
def source_files(root,product):
    def blob(path):return run('git','show',product+':'+path,cwd=root)
    listed=run('git','ls-tree','-rz','--name-only',product,'--','connectors',cwd=root).decode().split('\0')
    result={p:blob(p) for p in listed if p and not p.endswith('.test.mjs')}
    result['LICENSE']=blob('LICENSE')
    return result
def layout(names,mode):
    must(sha(('\n'.join(sorted(names))+'\n').encode())==LAYOUT[mode],'published layout drift in '+mode)
def preflight():
    """Cheap checks of the product source, before the long native build. Runs anywhere."""
    product=os.environ['PRODUCT'];root=Path.cwd()
    names=[*source_files(root,product),*('bin/'+n+'.exe' for n in ('oab','oab-server','open-agent-bridge'))]
    layout(names,'backend-only');layout([*names,'bin/oab-panel.exe'],'full')
    for path,key in (('backend/Cargo.toml','workspace'),('frontend/Cargo.toml',None)):
        manifest=tomllib.loads(run('git','show',product+':'+path,cwd=root).decode())
        must((manifest[key] if key else manifest)['package']['version']==VERSION,'wrong version in '+path)
    must(schema(root)>5,'no database migration from v2.4.0: upgrade.py and the release notes expect one')
    print(f'product {product} version {VERSION} schema {schema(root)}',flush=True)
def inspect_pe(p):
    b=p.read_bytes();o=struct.unpack_from('<I',b,60)[0]
    must(b[:2]==b'MZ' and b[o:o+4]==b'PE\0\0','bad Windows binary')
    machine,sections=struct.unpack_from('<HH',b,o+4);op=o+24
    must(machine==0x8664 and struct.unpack_from('<H',b,op)[0]==0x20b,'not PE32+ AMD64')
    subsystem=struct.unpack_from('<H',b,op+68)[0]
    must(subsystem==(2 if p.stem in ('oab-panel','oab-server') else 3),'wrong PE subsystem')
    # Validate absence of withheld custom icon resource; stock/no-resource is permitted.
    rva,size=struct.unpack_from('<II',b,op+112+8*2)
    if rva and size:
        sec=op+struct.unpack_from('<H',b,o+20)[0]
        matches=[]
        for i in range(sections):
            q=sec+40*i; vs,va,rs,rp=struct.unpack_from('<IIII',b,q+8)
            if va<=rva<va+rs:matches.append(rp+rva-va)
        must(len(matches)==1,'bad PE resource root')
        r=matches[0];named,ids=struct.unpack_from('<HH',b,r+12)
        must(16+(named+ids)*8<=size,'resource directory too short')
        kinds=[struct.unpack_from('<I',b,r+16+k*8)[0] for k in range(named+ids)]
        must(not set(kinds)&{3,14},'unexpected custom icon resource')
    vswhere=Path(os.environ['ProgramFiles(x86)'])/'Microsoft Visual Studio/Installer/vswhere.exe'
    vs=Path(run(vswhere,'-latest','-products','*','-requires','Microsoft.VisualStudio.Component.VC.Tools.x86.x64','-property','installationPath','-utf8').decode('utf-8-sig').strip())
    dumpbins=sorted(vs.glob('VC/Tools/MSVC/*/bin/Hostx64/x64/dumpbin.exe'))
    must(bool(dumpbins),'missing native dumpbin')
    deps=run(dumpbins[-1],'/NOLOGO','/DEPENDENTS',p).decode(errors='replace')
    dlls=sorted(set(m.group(1).lower() for m in re.finditer(r'(?im)^\s*([\w.+-]+\.dll)\s*$',deps)))
    must(bool(dlls),'missing PE import listing')
    for dll in dlls:
        must(not re.match(r'(msvcp\d|vcruntime\d|concrt\d|msys-|libgcc|libstdc|libwinpthread)',dll),'unbundled toolchain runtime: '+dll)
        must(dll.startswith(('api-ms-win-','ext-ms-win-')) or (Path(os.environ['SystemRoot'])/'System32'/dll).is_file(),'non-inbox DLL: '+dll)
    print(f'{p.name}: PE32+ AMD64 subsystem={subsystem} SHA256={sha(b)} imports={",".join(dlls)}',flush=True)
def main():
    must(os.name=='nt' and os.environ.get('GITHUB_ACTIONS')=='true','native GitHub-hosted Windows runner required')
    product=os.environ['PRODUCT'];root=Path.cwd()
    must(run('git','rev-parse','HEAD',cwd=root).decode().strip()==product,'wrong product revision')
    target=Path(os.environ['CARGO_TARGET_DIR'])/T/'release';dist=Path(os.environ['OAB_OUTPUT']);dist.mkdir()
    orig=source_files(root,product);sets=collect(root);bins={}
    for n in ['oab','oab-server','open-agent-bridge','oab-panel']:
        p=target/(n+'.exe');inspect_pe(p);bins['bin/'+p.name]=p.read_bytes()
    report={};checks=[]
    with tempfile.TemporaryDirectory() as scratch:
        for mode,notes in sets.items():
            is_full=mode=='full'
            files={**orig,**{n:b for n,b in bins.items() if is_full or n!='bin/oab-panel.exe'}}
            layout(files,mode);must(not set(files)&set(notes),'duplicate product/notice path')
            files.update(notes)
            files['notices/connector-inventory.json']=jbytes({n:sha(b) for n,b in sorted(orig.items()) if n.startswith('connectors/')})
            byname=[n.casefold() for n in files]
            must(len(byname)==len(set(byname)),'casefold name collision')
            arch=dist/(NAME+('' if is_full else '-backend-only')+'.zip')
            folder=Path(scratch)/mode
            with zipfile.ZipFile(arch,'x',zipfile.ZIP_DEFLATED,compresslevel=6) as z:
                for n,b in sorted(files.items()):
                    zi=zipfile.ZipInfo(safe(n),(2026,1,1,0,0,0));zi.compress_type=zipfile.ZIP_DEFLATED
                    zi.external_attr=0o100644<<16;z.writestr(zi,b)
            with zipfile.ZipFile(arch) as z:
                must(set(z.namelist())==set(files) and z.testzip() is None,'archive integrity')
                for n,b in files.items():must(z.read(n)==b,'archive bytes mismatch: '+n)
                z.extractall(folder)
            checks.append(sha(arch.read_bytes())+'  '+arch.name)
            report[mode]={n:sha((folder/n).read_bytes()) for n in files if n.startswith('bin/')}
            check(folder,is_full)
    must(all(report['full'][n]==h for n,h in report['backend-only'].items()),'backend binaries differ')
    (dist/'SHA256SUMS.txt').write_bytes(('\n'.join(sorted(checks))+'\n').encode())
    must(len(list(dist.iterdir()))==3,'unexpected asset')
    print('\n'.join(checks),flush=True)
if __name__=='__main__':preflight() if sys.argv[1:]==['--preflight'] else main()
