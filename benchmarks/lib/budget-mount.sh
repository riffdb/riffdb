# findmnt -T can list multiple mounts stacked on the same directory. Only
# the kernel mount ID of an open directory identifies the one in use.
budget_mount_field() {
    local path=$1 fields=$2 mount_id
    mount_id=$(awk '/^mnt_id:/ {print $2}' /proc/self/fdinfo/9 9<"$path") || return 1
    [[ $mount_id =~ ^[0-9]+$ ]] || return 1
    findmnt -rn -T "$path" -o "ID,$fields" |
        awk -v id="$mount_id" '
            $1 == id && NF > 1 { sub(/^[^ ]+ /, ""); value = $0; matches++ }
            END { if (matches != 1) exit 1; print value }
        '
}
