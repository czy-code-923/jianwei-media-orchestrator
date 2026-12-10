"""Original editorial category covers, independent of any library contents."""
import io,math
from pathlib import Path
from PIL import Image,ImageDraw,ImageFont
from . import config,db
from .security import digest

TITLES={
 'chinese_movies':('华语电影','CHINESE CINEMA','cinema','#a58470'),
 'western_movies':('欧美电影','WORLD CINEMA','cinema','#6d8692'),
 'asian_movies':('日韩电影','EAST ASIAN CINEMA','cinema','#8d8f79'),
 'other_movies':('其他电影','BEYOND THE SCREEN','cinema','#8a7f9a'),
 'chinese_tv':('国产剧','CHINESE DRAMA','city','#708b7e'),
 'korean_tv':('韩剧','KOREAN DRAMA','city','#aa8d87'),
 'western_tv':('欧美剧','WESTERN SERIES','city','#708495'),
 'japanese_tv':('日剧','JAPANESE DRAMA','city','#aa9a7b'),
 'other_tv':('其他剧集','STORIES EVERYWHERE','city','#8d8098'),
 'chinese_animation':('国漫','CHINESE ANIMATION','mountain','#6e8d89'),
 'japanese_animation':('日番','JAPANESE ANIMATION','orbit','#9a8b9f'),
 'other_animation':('其他动画','ANIMATION COLLECTION','orbit','#8794a3'),
 'documentary':('纪录片','THE WORLD, OBSERVED','mountain','#849578'),
 'variety':('综艺','LIFE ON STAGE','stage','#a48b73'),
 'concerts':('演唱会','LIVE IN CONCERT','stage','#6c3e65'),
 'music':('音乐','SOUND & SILENCE','record','#7d8d9f'),
}

def cover(key,portrait=False):
    from .media import atomic_write
    title,subtitle,motif,accent=TITLES[key];w,h=(720,1080) if portrait else (1280,720)
    root=config.ROOT/'metadata'/'library-covers-v1';path=root/(key+('-portrait' if portrait else '')+'.jpg')
    if path.is_file():return path
    image=Image.new('RGB',(w,h),'#eeeae3');d=ImageDraw.Draw(image)
    # Flat ink, generous margins and simple drafted shapes: no AI imagery,
    # poster montage, current-resource collage, or fabricated photography.
    fontroot=Path('/usr/share/fonts/opentype/noto')
    def font(size,serif=False):
        p=fontroot/('NotoSerifCJK-Regular.ttc' if serif else 'NotoSansCJK-Regular.ttc')
        return ImageFont.truetype(str(p),size) if p.is_file() else ImageFont.load_default(size=size)
    margin=65;dark='#3d4847';muted='#78807b';cx=w*.73 if not portrait else w*.5;cy=h*.43;scale=210 if not portrait else 230
    d.rectangle((margin,margin,w-margin,h-margin),outline='#d7d2ca',width=1)
    d.line((margin,margin+65,w-margin,margin+65),fill='#d7d2ca',width=1)
    d.text((margin+25,margin+23),'见微  /  媒体收藏',font=font(18),fill=muted)
    d.text((w-margin-95,margin+21),'%02d'%(list(TITLES).index(key)+1),font=font(23),fill=accent)
    if motif=='cinema':
        for dx in (-.45,.45):
            x=cx+scale*dx;y=cy-scale*.25;radius=scale*.48
            d.ellipse((x-radius,y-radius,x+radius,y+radius),outline=accent,width=5)
            for i in range(5):
                a=i*math.tau/5;r=radius*.5;xx=x+math.cos(a)*r;yy=y+math.sin(a)*r
                d.ellipse((xx-16,yy-16,xx+16,yy+16),fill=accent)
        d.rounded_rectangle((cx-scale*.75,cy+scale*.2,cx+scale*.65,cy+scale*.7),radius=16,outline=accent,width=5)
        d.polygon([(cx+scale*.65,cy+scale*.32),(cx+scale*1.02,cy+scale*.15),(cx+scale*1.02,cy+scale*.8),(cx+scale*.65,cy+scale*.6)],outline=accent,width=5)
    elif motif=='city':
        for i,height in enumerate((.45,.8,1,.7,.4)):
            x=cx-scale*.9+i*scale*.37;y=cy+scale*.6;top=y-height*scale*1.5
            d.rectangle((x,top,x+scale*.27,y),outline=accent,width=4)
            for j in range(int(height*5)):
                d.line((x+10,top+22+j*31,x+scale*.27-10,top+22+j*31),fill=accent,width=2)
        d.line((cx-scale,cy+scale*.65,cx+scale,cy+scale*.65),fill=accent,width=4)
    elif motif=='mountain':
        d.ellipse((cx+65,cy-160,cx+140,cy-85),fill=accent)
        for i in range(3):
            y=cy+i*48;points=[(cx-scale,y+120),(cx-scale*.5,y-30-i*15),(cx-scale*.2,y+30),(cx+scale*.3,y-100+i*22),(cx+scale,y+120)]
            d.line(points,fill=accent,width=3)
        for i in range(3):d.arc((cx-210,cy+140+i*18,cx+200,cy+210+i*18),0,180,fill=accent,width=2)
    elif motif=='orbit':
        for radius in (scale*.35,scale*.7,scale):d.ellipse((cx-radius,cy-radius*.6,cx+radius,cy+radius*.6),outline=accent,width=3)
        for dx,dy,r in ((-.8,.25,20),(.5,-.4,30),(0,0,54)):d.ellipse((cx+scale*dx-r,cy+scale*dy-r,cx+scale*dx+r,cy+scale*dy+r),fill=accent)
    elif motif=='record':
        for r in (185,165,145,125,48):d.ellipse((cx-r,cy-r,cx+r,cy+r),outline=accent,width=4 if r==185 else 2)
        d.ellipse((cx-9,cy-9,cx+9,cy+9),fill=accent)
        d.line((cx+190,cy-190,cx+190,cy+50,cx+80,cy+130),fill=accent,width=8)
    else:
        d.arc((cx-210,cy-200,cx+210,cy+200),180,360,fill=accent,width=4)
        for dx in (-170,170):d.line((cx+dx,cy,cx+dx,cy+170),fill=accent,width=5)
        d.line((cx-210,cy+170,cx+210,cy+170),fill=accent,width=4)
        for dx in (-130,0,130):d.line((cx+dx,cy-170,cx+dx*.4,cy+110),fill='#c3b7a5',width=2)
    y=h-250 if portrait else h-245
    d.text((margin+30,y),title,font=font(56 if portrait else 67,True),fill=dark)
    d.text((margin+32,y+100),subtitle,font=font(19),fill=muted)
    d.line((margin+30,h-105,w-margin-30,h-105),fill='#d7d2ca',width=1)
    d.text((margin+30,h-95),'JIANWEI  ·  SELECTED LIBRARY',font=font(13),fill=muted)
    raw=io.BytesIO();image.save(raw,'JPEG',quality=93);atomic_write(path,raw.getvalue());return path

def apply(emby,keys=None):
    from . import libraries,artwork,library_collage
    existing=emby.api('GET','/Library/VirtualFolders').json();updated=[]
    for key,name,_ in libraries.CATALOG:
        if keys is not None and key not in keys:continue
        matches=[x for x in existing if x.get('Name')==name or '/media/jianwei/catalog/'+key in x.get('Locations',[])]
        for row in matches:
            item=row.get('ItemId')
            if not item:continue
            path=library_collage.cover(key);artwork.sync_item(emby,item,{'Primary':path,'Thumb':path,'Backdrop':path},force=True)
            updated.append({'name':name,'id':item,'path':str(path)})
    db.audit('library_artwork','已设置固定精选海报的彩色分类封面；独立于当前入库资源，后续资源变化不自动替换',details={'count':len(updated)})
    return {'ok':True,'items':updated}
