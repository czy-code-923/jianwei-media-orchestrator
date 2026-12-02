from PIL import Image
from orchestrator import config,library_art
from test_workflow import isolated

def test_category_covers_do_not_depend_on_resources_and_keep_roles():
    assert len(library_art.TITLES)==15
    signatures=set()
    for key in library_art.TITLES:
        path=library_art.cover(key)
        with Image.open(path) as image:assert image.size==(1280,720)
        assert path==library_art.cover(key)
        signatures.add(path.read_bytes())
    assert len(signatures)==15
    with Image.open(library_art.cover('chinese_animation',portrait=True)) as image:assert image.size==(720,1080)
