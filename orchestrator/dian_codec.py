"""Public MADREEL navigation format v1 (not an authentication protocol)."""
import base64

def route(media_type,media_id,season=0):
    if media_type not in ('movie','tv') or type(media_id) is not int or not 0<media_id<2**53 or type(season) is not int or not 0<=season<=1000:raise ValueError('请提供有效TMDB类型、编号和季数')
    raw=f'1|tmdb|{media_type}|{media_id}|{season}'.encode();mask=bytes((55,161,92,233))
    key=base64.urlsafe_b64encode(bytes(v^mask[i%4] for i,v in enumerate(raw))).decode().rstrip('=')
    return 'https://m.dian115.com/r/'+key
