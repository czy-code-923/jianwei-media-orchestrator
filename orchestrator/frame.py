"""Child-only decode limits, separate from the API/worker process."""
import os,resource,sys

def main():
    os.nice(15)
    resource.setrlimit(resource.RLIMIT_DATA,(128*1024**2,128*1024**2))
    resource.setrlimit(resource.RLIMIT_CPU,(20,20))
    os.execvp('ffmpeg',['ffmpeg',*sys.argv[1:]])

if __name__=='__main__':main()
