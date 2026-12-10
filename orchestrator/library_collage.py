"""Fixed, curated poster collections; no dependency on downloaded resources."""
import io,json
from pathlib import Path
from PIL import Image,ImageDraw,ImageFont,ImageOps,ImageFilter
from . import config,db,artwork
from .media import TMDB,atomic_write

# Each selection is deliberately independent of the local library. Dates guard
# against remakes and same-name entries; only public image URLs are persisted.
SELECTIONS={
 'chinese_movies':('movie','#694c3e',[('流浪地球2',2023),('霸王别姬',1993),('卧虎藏龙',2000)]),
 'western_movies':('movie','#243c58',[('Interstellar',2014),('Inception',2010),('La La Land',2016)]),
 'asian_movies':('movie','#40565b',[('千与千寻',2001),('寄生虫',2019),('情书',1995)]),
 'other_movies':('movie','#755332',[('3 Idiots',2009),('Children of Heaven',1997),('City of God',2002)]),
 'chinese_tv':('tv','#385446',[('漫长的季节',2023),('琅琊榜',2015),('狂飙',2023)]),
 'korean_tv':('tv','#64516a',[('请回答1988',2015),('我的大叔',2018),('黑暗荣耀',2022)]),
 'western_tv':('tv','#34445a',[('Breaking Bad',2008),('Game of Thrones',2011),('The Crown',2016)]),
 'japanese_tv':('tv','#4e575c',[('半泽直树',2013),('非自然死亡',2018),('孤独的美食家',2012)]),
 'other_tv':('tv','#705c3f',[('I Told Sunset About You',2020),('Panchayat',2020),('Delhi Crime',2019)]),
 'chinese_animation':('tv','#375d67',[('牧神记',2024),('斗罗大陆',2018),('凡人修仙传',2020)]),
 'japanese_animation':('tv','#5b4970',[('葬送的芙莉莲',2023),('进击的巨人',2013),('夏目友人帐',2008)]),
 'other_animation':('tv','#4b4d78',[('Arcane',2021),('Love Death Robots',2019),('Avatar The Last Airbender',2005)]),
 'documentary':('tv','#2b5e60',[('Planet Earth',2006),('Blue Planet II',2017),('航拍中国',2017)]),
 'variety':('tv','#78513f',[('国家宝藏',2017),('明星大侦探',2016),('The Grand Tour',2016)]),
 'music':('movie','#6c3e65',[('Taylor Swift The Eras Tour',2023),('Stop Making Sense',1984),('Hans Zimmer Live in Prague',2017)]),
 'concerts':('movie','#694e7a',[('Taylor Swift The Eras Tour',2023),('Stop Making Sense',1984),('Hans Zimmer Live in Prague',2017)]),
}

def samples(key,directory):
    manifest=directory/(key+'-sources.json')
    if manifest.is_file():return json.loads(manifest.read_text())
    rows=db.connectors('tmdb')
    if not rows:raise ValueError('请先连接 TMDB，以取得分类封面的固定精选海报')
    provider=TMDB(rows[0]);kind,_,choices=SELECTIONS[key];result=[]
    for title,year in choices:
        data=provider.get('search/'+kind,query=title,include_adult='false')
        selected=next((x for x in data.get('results',[]) if str(x.get('release_date') or x.get('first_air_date',''))[:4]==str(year) and x.get('poster_path')),None)
        if selected and selected['id'] not in {x['id'] for x in result}:
            result.append({'id':selected['id'],'title':selected.get('title') or selected.get('name'),'year':year,'poster':artwork.tmdb_image(selected['poster_path'],'w780'),'source':'TMDB','page':'https://www.themoviedb.org/'+kind+'/'+str(selected['id'])})
    if len(result)<2:raise ValueError('分类海报资料不足，已保留当前封面，请稍后重试：'+key)
    atomic_write(manifest,json.dumps(result,ensure_ascii=False,indent=2).encode());return result

def cover(key):
    from .library_art import TITLES
    directory=config.ROOT/'metadata'/'library-covers-v2';directory.mkdir(parents=True,exist_ok=True)
    path=directory/(key+'.jpg')
    if path.is_file():return path
    selected=samples(key,directory);posters=[]
    for data in selected:
        saved=directory/('tmdb-'+str(data['id'])+'.jpg')
        if artwork.fetch(data['poster'],saved):posters.append(saved)
    if len(posters)<2:raise ValueError('分类封面海报获取失败，当前封面保留：'+key)
    title,subtitle,_,_=TITLES[key];color=SELECTIONS[key][1];w,h=1280,720
    bg=Image.new('RGBA',(w,h),color)
    with Image.open(posters[0]) as poster:
        backdrop=ImageOps.fit(poster.convert('RGB'),(w,h)).filter(ImageFilter.GaussianBlur(55)).convert('RGBA')
    bg=Image.blend(bg,backdrop,.26)
    for i,p in enumerate(posters):
        with Image.open(p) as poster:
            card=ImageOps.fit(poster.convert('RGBA'),(280,420))
        card=card.rotate((i-1)*-8,Image.Resampling.BICUBIC,expand=True)
        x,y=650+i*180,95+abs(i-1)*38
        shadow=Image.new('RGBA',bg.size);sd=ImageDraw.Draw(shadow);sd.rounded_rectangle((x+3,y+16,x+card.width+3,y+card.height+16),radius=20,fill=(0,0,0,100));shadow=shadow.filter(ImageFilter.GaussianBlur(18));bg.alpha_composite(shadow)
        # The rotated alpha already masks corners of the card.
        bg.alpha_composite(card,(x,y))
    overlay=Image.new('RGBA',(w,h));draw=ImageDraw.Draw(overlay)
    for x in range(900):draw.line((x,0,x,h),fill=(8,16,27,int(190*max(0,1-x/900))))
    for y in range(400,h):draw.line((0,y,w,y),fill=(8,16,27,int(170*(y-400)/320)))
    bg.alpha_composite(overlay);draw=ImageDraw.Draw(bg)
    def font(size,serif=False):
        name='NotoSerifCJK-Regular.ttc' if serif else 'NotoSansCJK-Regular.ttc';p=Path('/usr/share/fonts/opentype/noto')/name
        return ImageFont.truetype(str(p),size) if p.exists() else ImageFont.load_default(size=size)
    draw.text((72,68),'见微  /  精选媒体库',font=font(22),fill='#e2e5e8')
    draw.text((72,278),title,font=font(78,True),fill='#ffffff')
    draw.text((76,392),subtitle,font=font(21),fill='#e1e5ea')
    draw.line((76,459,345,459),fill='#babdc4',width=1)
    draw.text((76,493),'电影 · 剧集 · 每一份期待' if key!='music' else '演唱会 · 现场 · 音乐收藏',font=font(20),fill='#e4e5e8')
    draw.text((76,616),'JIANWEI   /   '+str(list(SELECTIONS).index(key)+1).zfill(2),font=font(17),fill='#d6dbe1')
    draw.text((w-282,657),'POSTER ARTWORK VIA TMDB',font=font(13),fill='#bec6d0')
    out=io.BytesIO();bg.convert('RGB').save(out,'JPEG',quality=94);atomic_write(path,out.getvalue());return path
