package com.streamflix.utils

import org.apache.hadoop.fs.{FileStatus, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission

import java.io.File

class WinLocalFileSystem extends RawLocalFileSystem {

  override def setPermission(p: Path, permission: FsPermission): Unit = {}

  override def listStatus(f: Path): Array[FileStatus] = {
    val file = new File(f.toUri.getPath)
    if (!file.exists()) return Array.empty
    if (file.isFile) return Array(getFileStatus(f))
    val files = file.listFiles()
    if (files == null) return Array.empty
    files.map(child => getFileStatus(new Path(child.getAbsolutePath)))
  }

  override def mkdirs(f: Path, permission: FsPermission): Boolean = {
    val file = new File(f.toUri.getPath)
    file.mkdirs()
    true
  }
}