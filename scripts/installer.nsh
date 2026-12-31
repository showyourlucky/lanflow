; Included by the Windows installer (mygo.json: windows.installerInclude).
;
; The installer finds the folder of an installed copy through its own
; uninstall entry, which is named after the app's identifier. Versions up
; to 0.1.9 used the identifier com.example.lanflow, so an installer of a
; later version would miss a copy of theirs in a folder the user chose
; and install a second one into the default folder. customInit points it
; at that folder instead, unless this version has an entry of its own or
; the folder was given on the command line (/D=).

; Increase solid LZMA dictionary size (default 8 MB) so the three Go binaries
; (Lanflow.exe, mihomo.exe, lanflow-helper.exe) share cross-file compression
; across the solid stream.
SetCompressorDictSize 64

!macro customInit
  ReadRegStr $0 HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\com.lanflow.app" "InstallLocation"
  StrCmp $0 "" 0 lanflow_init_done
  StrCmp $INSTDIR "$LOCALAPPDATA\Programs\Lanflow" 0 lanflow_init_done
  ReadRegStr $0 HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\com.example.lanflow" "InstallLocation"
  StrCmp $0 "" lanflow_init_done
  StrCpy $1 $0 1
  StrCmp $1 '"' 0 lanflow_unquote_tail
  StrCpy $0 $0 "" 1
  lanflow_unquote_tail:
  StrCpy $1 $0 1 -1
  StrCmp $1 '"' 0 lanflow_set_instdir
  StrCpy $0 $0 -1
  lanflow_set_instdir:
  StrCmp $0 "" lanflow_init_done
  StrCpy $INSTDIR $0
  lanflow_init_done:
!macroend

!macro customInstall
  ; Apply Windows 10/11 transparent NTFS CompactOS LZX compression to the
  ; installed directory. This shrinks on-disk footprint by ~60-65% without
  ; altering file bytes/SHA-256 or increasing private working-set RAM.
  ; /i ignores errors on non-NTFS volumes (e.g., exFAT/FAT32).
  nsExec::Exec '"$SYSDIR\compact.exe" /c /s:"$INSTDIR" /i /q /exe:lzx'
  Pop $0
!macroend

!macro customUnInstall
  ; 便携数据目录位于 <安装目录>\data（internal/app），而卸载程序末尾会执行
  ; RMDir /r "$INSTDIR" 删除整个安装目录。
  ; 这里在删除前先把 data 迁出并覆盖到 %APPDATA%\Lanflow，供后续重装自动迁回：
  ; 1. 若 %APPDATA%\Lanflow 已存在，先改名为 Lanflow.old，避免新旧文件混杂；
  ; 2. 优先同盘 Rename；跨盘时使用 robocopy /E 纯复制（不动源目录），校验退出码；
  ; 3. 迁出成功后再删掉 Lanflow.old，由后续 RMDir /r 清理安装目录；
  ; 4. 任一步失败则回滚 Lanflow.old 并 Abort 中止卸载，防止误删 $INSTDIR\data。
  IfFileExists "$INSTDIR\data\*.*" 0 lanflow_data_kept
    Push $0
    ; 清理可能残留的历史临时备份目录，确保 Rename 目标名可用。
    RMDir /r "$APPDATA\Lanflow.old"
    IfFileExists "$APPDATA\Lanflow\*.*" 0 lanflow_old_ready
      ClearErrors
      Rename "$APPDATA\Lanflow" "$APPDATA\Lanflow.old"
      IfErrors lanflow_data_abort
    lanflow_old_ready:
    ; 同盘直接原子重命名，瞬间完成。
    ClearErrors
    Rename "$INSTDIR\data" "$APPDATA\Lanflow"
    IfErrors 0 lanflow_data_moved
    ; 跨盘回退：使用 /E 纯复制而非 /MOVE，确保复制失败时 $INSTDIR\data 完好无损。
    nsExec::Exec 'robocopy "$INSTDIR\data" "$APPDATA\Lanflow" /E /NFL /NDL /NJH /NJS'
    Pop $0
    ; nsExec 启动失败会返回 "error"/"timeout"；robocopy 退出码 0-7 均表示成功，>=8 或负数为失败。
    StrCmp $0 "error" lanflow_data_restore
    StrCmp $0 "timeout" lanflow_data_restore
    IntCmp $0 8 lanflow_data_restore 0 lanflow_data_restore
    IntCmp $0 0 lanflow_data_moved lanflow_data_restore lanflow_data_moved
    lanflow_data_restore:
      ; 复制失败：清除不完整的目标目录，并将旧目录还原回 %APPDATA%\Lanflow。
      RMDir /r "$APPDATA\Lanflow"
      IfFileExists "$APPDATA\Lanflow.old\*.*" 0 lanflow_data_abort
        Rename "$APPDATA\Lanflow.old" "$APPDATA\Lanflow"
    lanflow_data_abort:
      Pop $0
      MessageBox MB_OK|MB_ICONSTOP "备份用户数据目录（$INSTDIR\data）失败，已中止卸载以避免数据丢失。请先关闭占用该目录的程序或手动备份后重试。" /SD IDOK
      Abort
    lanflow_data_moved:
      ; 新数据已安全就位，删除暂存的旧目录。
      RMDir /r "$APPDATA\Lanflow.old"
      Pop $0
    lanflow_data_kept:
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Run" "lanflow.service"
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Run" "Lanflow"
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Explorer\StartupApproved\Run" "lanflow.service"
  DeleteRegValue HKCU "Software\Microsoft\Windows\CurrentVersion\Explorer\StartupApproved\Run" "Lanflow"
!macroend
