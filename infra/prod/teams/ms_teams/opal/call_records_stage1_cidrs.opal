rename_col sn:site_networks
flatten_single sn


make_col
    cidr:string(_c_sn_value.cidr)

unset_keys
set_primary_key cidr

pick_col
    @."Valid From",
    @."Valid To",
    cidr,
    site_code,
    campus_code


filter not is_null(cidr)
