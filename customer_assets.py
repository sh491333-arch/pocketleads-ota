"""Derive the customer tree from the same validated beta sources."""
from pathlib import Path
import shutil,re,sys,subprocess,zipfile

def clean(root):
    root=Path(root)
    shutil.rmtree(root/'modules/super-admin')
    def replace(file,pattern,repl=''):
        path=root/file
        src=path.read_text(encoding='utf8')
        value,n=re.subn(pattern,repl,src,flags=re.S|re.M)
        if not n: raise ValueError('Review changed admin hook in '+file)
        path.write_text(value,encoding='utf8')
    replace('views/index.html',r'(?<= )(?:isAdminApp|setAdminToken|setOtaChannel|getEdgeExpiry) (?=[^"\n]*"\.split)')
    replace('views/index.html',r'<!-- QA_ONLY -->.*?<!-- END_QA -->')
    replace('views/index.html',r'^[^\n]*(?:plProfileBackToAdminMenuBtn|plProfileSuperAdminMenuBtn|/modules/super-admin/)[^\n]*\n')
    replace('profile-helpdesk.js',r"if \(action === 'back_to_super_admin'\).*?(?=if \(action === 'partner'\))")
    replace('libs/partner-hub.js',r'if \(window\.PocketLeadsSuperAdmin.*?(?=let el = document.getElementById)')
    replace('libs/account.js',r'  try \{\s*const isCustomerApk = .*?(?=  await persist\(d, resolvedKey)')
    replace('libs/account.js',r'async function applyImpersonatedSession.*?(?=function savedLeadDebit)')
    replace('libs/account.js',',applyImpersonatedSession,',',')
    replace('libs/account.js',r'    const isAdminApk = .*?if \(isAdminApk\) return;')
    replace('libs/account.js',r', Admin APK bypasses automatically')
    replace('modules/shared-api.js',r'^  const (?:SA_TOKEN_KEY|IMPERSONATE_BACKUP_KEY) = [^\n]+|^  // Strictly reads the CURRENTLY[^\n]+|  // Strictly isolated Super Admin.*?(?=  async function postApi)|    getSuperAdminToken,')
    replace('settings-page.html',r'<!-- OTA Channel Section.*?(?=<!-- Account Section)')
    replace('assets/js/settings-page.js',r'// UX-01: Native OTA Channel Switcher.*\Z')
    for f in root.rglob('*'):
        if f.suffix in ('.js','.html','.css','.json'):
            content=f.read_text(encoding='utf8')
            if re.search(r'super[-_ ]?admin|pl_sa_|pl_admin_permissions|impersonat|pl_is_master_owner|setAdminToken|otaChannelSelect|isAdminApp',content,re.I):
                raise ValueError('Unexpected admin hook '+str(f))
            if f.suffix=='.js' and f.name in ['account.js','shared-api.js','partner-hub.js','settings-page.js','profile-helpdesk.js']:subprocess.run(['node','--check',str(f)],check=True)
def package(src,target):
    with zipfile.ZipFile(target,'w',zipfile.ZIP_DEFLATED) as z:
        for f in sorted(Path(src).rglob('*')):
            if f.is_file():
                item=zipfile.ZipInfo(f.relative_to(src).as_posix())
                z.writestr(item,f.read_bytes(),compress_type=zipfile.ZIP_DEFLATED)
if __name__=='__main__':
    customer=Path(sys.argv[2])
    if customer.exists():shutil.rmtree(customer)
    shutil.copytree(sys.argv[1],customer)
    clean(customer)
    if len(sys.argv)>3:package(customer,sys.argv[3])
