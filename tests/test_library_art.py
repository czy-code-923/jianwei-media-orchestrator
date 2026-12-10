from PIL import Image
from orchestrator import config,library_art
from test_workflow import isolated

def test_category_covers_do_not_depend_on_resources_and_keep_roles():
    assert set(library_art.TITLES)=={key for key,_,_ in __import__('orchestrator.libraries',fromlist=['CATALOG']).CATALOG}
    signatures=set()
    for key in library_art.TITLES:
        path=library_art.cover(key)
        with Image.open(path) as image:assert image.size==(1280,720)
        assert path==library_art.cover(key)
        signatures.add(path.read_bytes())
    assert len(signatures)==len(library_art.TITLES)
    with Image.open(library_art.cover('chinese_animation',portrait=True)) as image:assert image.size==(720,1080)

def test_color_collage_uses_fixed_source_posters_and_requires_two(monkeypatch):
    from orchestrator import library_collage,artwork
    folder=config.ROOT/'metadata'/'library-covers-v2';folder.mkdir(parents=True)
    for i,color in enumerate(('red','teal','blue')):Image.new('RGB',(100,150),color).save(folder/('tmdb-'+str(i)+'.jpg'))
    calls=[]
    def samples(key,directory):calls.append(key);return [{'id':i,'poster':'https://image.tmdb.org/fixture'+str(i)} for i in range(3)]
    monkeypatch.setattr(library_collage,'samples',samples)
    monkeypatch.setattr(artwork,'fetch',lambda url,path:path.exists())
    path=library_collage.cover('chinese_movies')
    with Image.open(path) as image:assert image.size==(1280,720) and len(image.getcolors(1280*720))>10
    assert library_collage.cover('chinese_movies')==path and len(calls)==1
